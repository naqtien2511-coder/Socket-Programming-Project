#!/usr/bin/env python3
"""
LAN Chat & File Sharing Application (Command-Line Peer-to-Peer)
---------------------------------------------------------------
Features:
1. UDP Broadcast Peer Discovery & Online Status (every 3s, 10s timeout)
2. TCP Framed Chat & Concurrent Connections (MSG, FILE, BYE, HELLO)
3. Multi-peer Unread Message Queue & History Preservation
4. Non-blocking Concurrent File Transfer over Dedicated TCP Socket with Progress
5. Responsive Console UI: Manual Input-Line Redraw (ANSI + per-key buffer)
   so incoming messages or notifications never break half-typed input.
"""

import argparse
import os
import socket
import sys
import threading
import time

# ===========================================================================
# Cross-platform Console Key Reader & ANSI Setup
# ===========================================================================
if os.name == "nt":
    import msvcrt
    os.system("")  # Enable ANSI escape sequences in Windows Console

    def get_key():
        ch = msvcrt.getwch()
        if ch in ("\x00", "\xe0"):
            msvcrt.getwch()
            return None
        return ch

    def setup_terminal():
        return None

    def restore_terminal(_):
        pass
else:
    import termios
    import tty

    def get_key():
        ch = sys.stdin.read(1)
        if ch == "\x1b":
            sys.stdin.read(2)
            return None
        return ch

    def setup_terminal():
        try:
            old = termios.tcgetattr(sys.stdin)
            tty.setcbreak(sys.stdin.fileno())
            return old
        except Exception:
            return None

    def restore_terminal(old):
        if old is not None:
            try:
                termios.tcsetattr(sys.stdin, termios.TCSADRAIN, old)
            except Exception:
                pass


# ===========================================================================
# Global Constants & Shared State
# ===========================================================================
CLEAR_LINE = "\r\033[K"
UDP_PORT_DEFAULT = 9999
BROADCAST_INTERVAL = 3.0
PEER_TIMEOUT = 10.0
CHUNK_SIZE = 65536


class PeerInfo:
    def __init__(self, name, ip, tcp_port, status="online"):
        self.name = name
        self.ip = ip
        self.tcp_port = int(tcp_port)
        self.status = status
        self.last_seen = time.time()


class LANChatNode:
    def __init__(self, name, tcp_port=5000, udp_port=UDP_PORT_DEFAULT, bcast_ip="255.255.255.255", no_raw_ui=False):
        self.name = name
        self.tcp_port = int(tcp_port)
        self.udp_port = int(udp_port)
        self.bcast_ip = bcast_ip
        self.status = "online"
        self.running = True
        self.no_raw_ui = no_raw_ui

        # UI state
        self.buffer = ""
        self.screen_lock = threading.Lock()

        # Shared Data Structures (Protected by state_lock)
        self.state_lock = threading.Lock()
        self.peers = {}               # name -> PeerInfo
        self.active_sockets = {}      # name -> socket.socket (persistent chat TCP connection)
        self.unread_counts = {}       # name -> int
        self.chat_history = {}        # name -> list of formatted strings
        self.current_partner = None   # name of active chat peer (or None)

        # Ensure downloads directory exists
        self.download_dir = os.path.join(os.getcwd(), "downloads")
        os.makedirs(self.download_dir, exist_ok=True)

    # -----------------------------------------------------------------------
    # Console Output & Redraw Management
    # -----------------------------------------------------------------------
    def get_prompt(self):
        return "> "

    def show_message(self, line):
        """Thread-safe print above the current typing line, then redraw prompt + buffer."""
        with self.screen_lock:
            if self.no_raw_ui:
                print(line, flush=True)
            else:
                sys.stdout.write(CLEAR_LINE)
                sys.stdout.write(line + "\n")
                sys.stdout.write(self.get_prompt() + self.buffer)
                sys.stdout.flush()

    def update_Inline_Progress(self, status_line):
        """Prints or updates a progress message safely without losing user input."""
        self.show_message(status_line)

    # -----------------------------------------------------------------------
    # TCP Framing Helpers
    # -----------------------------------------------------------------------
    @staticmethod
    def recv_exact(sock, num_bytes):
        """Loop on recv() until exactly num_bytes are read or EOF occurs."""
        buf = bytearray()
        while len(buf) < num_bytes:
            chunk = sock.recv(min(CHUNK_SIZE, num_bytes - len(buf)))
            if not chunk:
                return None
            buf.extend(chunk)
        return bytes(buf)

    @staticmethod
    def recv_header_line(sock):
        """Read byte-by-byte until '\n' to extract framing header."""
        buf = bytearray()
        while True:
            b = sock.recv(1)
            if not b:
                return None
            if b == b"\n":
                break
            buf.extend(b)
            if len(buf) > 4096:
                raise ValueError("Header line exceeded maximum length (4096 bytes)")
        return buf.decode("utf-8", errors="replace")

    @staticmethod
    def send_framed_msg(sock, sender_name, text):
        payload = text.encode("utf-8")
        header = f"MSG|{sender_name}|{len(payload)}\n".encode("utf-8")
        sock.sendall(header + payload)

    @staticmethod
    def send_framed_hello(sock, sender_name, tcp_port):
        header = f"HELLO|{sender_name}|{tcp_port}\n".encode("utf-8")
        sock.sendall(header)

    @staticmethod
    def send_framed_bye(sock, sender_name):
        try:
            header = f"BYE|{sender_name}\n".encode("utf-8")
            sock.sendall(header)
        except OSError:
            pass

    # -----------------------------------------------------------------------
    # 1. UDP Presence Broadcaster & Listener
    # -----------------------------------------------------------------------
    def _create_udp_socket(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        return s

    def udp_broadcaster_loop(self):
        s = self._create_udp_socket()
        while self.running:
            msg = f"HELLO|{self.name}|{self.tcp_port}|{self.status}".encode("utf-8")
            try:
                s.sendto(msg, (self.bcast_ip, self.udp_port))
            except OSError:
                try:
                    s.sendto(msg, ("127.255.255.255", self.udp_port))
                except OSError:
                    pass
            # Also check for peer timeouts every cycle
            self._cleanup_stale_peers()
            for _ in range(int(BROADCAST_INTERVAL * 10)):
                if not self.running:
                    break
                time.sleep(0.1)
        s.close()

    def udp_listener_loop(self):
        s = self._create_udp_socket()
        try:
            s.bind(("", self.udp_port))
        except OSError as e:
            self.show_message(f"[!] UDP bind error on port {self.udp_port}: {e}")
            return

        s.settimeout(1.0)
        while self.running:
            try:
                data, addr = s.recvfrom(1024)
            except socket.timeout:
                continue
            except OSError:
                break

            msg = data.decode("utf-8", errors="replace").strip()
            parts = msg.split("|")
            if len(parts) != 4 or parts[0] != "HELLO":
                continue

            _, peer_name, peer_port_str, peer_status = parts
            if peer_name == self.name:
                continue  # Ignore our own broadcast

            try:
                peer_port = int(peer_port_str)
            except ValueError:
                continue

            peer_ip = addr[0]
            notify_msg = None
            with self.state_lock:
                if peer_name not in self.peers:
                    self.peers[peer_name] = PeerInfo(peer_name, peer_ip, peer_port, peer_status)
                    notify_msg = f"[*] {peer_name} ({peer_ip}:{peer_port}) is now {peer_status}"
                else:
                    p = self.peers[peer_name]
                    old_status = p.status
                    p.ip = peer_ip
                    p.tcp_port = peer_port
                    p.status = peer_status
                    p.last_seen = time.time()
                    if old_status != peer_status:
                        notify_msg = f"[*] {peer_name} changed status to {peer_status}"

            if notify_msg:
                self.show_message(notify_msg)
        s.close()

    def _cleanup_stale_peers(self):
        now = time.time()
        removed = []
        with self.state_lock:
            for name, p in list(self.peers.items()):
                if now - p.last_seen > PEER_TIMEOUT:
                    removed.append(name)
                    del self.peers[name]
                    if self.current_partner == name:
                        self.current_partner = None
        for name in removed:
            self.show_message(f"[*] {name} went offline (timeout)")

    # -----------------------------------------------------------------------
    # 2. TCP Acceptor & Receiver Threads
    # -----------------------------------------------------------------------
    def tcp_acceptor_loop(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            srv.bind(("", self.tcp_port))
            srv.listen(10)
        except OSError as e:
            self.show_message(f"[!] Critical: Cannot bind TCP port {self.tcp_port}: {e}")
            self.running = False
            return

        srv.settimeout(1.0)
        while self.running:
            try:
                conn, addr = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            t = threading.Thread(target=self.tcp_connection_handler, args=(conn, addr), daemon=True)
            t.start()
        srv.close()

    def tcp_connection_handler(self, conn, addr, expected_peer=None):
        """Handles incoming framed messages (HELLO, MSG, FILE, BYE) on a single TCP connection."""
        peer_name = expected_peer
        is_file_connection = False
        try:
            while self.running:
                header = self.recv_header_line(conn)
                if header is None:
                    break  # EOF / Disconnected

                parts = header.split("|")
                cmd = parts[0]

                if cmd == "HELLO" and len(parts) >= 3:
                    peer_name = parts[1]
                    peer_port = int(parts[2])
                    with self.state_lock:
                        self.active_sockets[peer_name] = conn
                        if peer_name not in self.peers:
                            self.peers[peer_name] = PeerInfo(peer_name, addr[0], peer_port, "online")

                elif cmd == "MSG" and len(parts) >= 3:
                    sender = parts[1]
                    length = int(parts[2])
                    payload = self.recv_exact(conn, length)
                    if payload is None:
                        break
                    text = payload.decode("utf-8", errors="replace")
                    with self.state_lock:
                        if peer_name is None:
                            self.active_sockets.setdefault(sender, conn)
                        peer_name = sender
                        formatted = f"[{sender}] {text}"
                        self.chat_history.setdefault(sender, []).append(formatted)
                        is_current = (self.current_partner == sender)
                        if not is_current:
                            self.unread_counts[sender] = self.unread_counts.get(sender, 0) + 1
                            unread_cnt = self.unread_counts[sender]

                    if is_current:
                        self.show_message(formatted)
                    else:
                        self.show_message(f"[*] New message from {sender} ({unread_cnt} unread)")

                elif cmd == "FILE" and len(parts) >= 4:
                    is_file_connection = True
                    sender = parts[1]
                    raw_filename = os.path.basename(parts[2])
                    filesize = int(parts[3])
                    self._receive_file_stream(conn, sender, raw_filename, filesize)
                    break  # Dedicated file transfer socket closes after 1 file

                elif cmd == "BYE":
                    sender = parts[1] if len(parts) >= 2 else (peer_name or "Peer")
                    peer_name = sender
                    break

        except Exception as e:
            if self.running and not is_file_connection:
                self.show_message(f"[!] Connection error with {peer_name or addr[0]}: {e}")
        finally:
            try:
                conn.close()
            except OSError:
                pass
            if peer_name and not is_file_connection:
                with self.state_lock:
                    is_active = self.active_sockets.get(peer_name) is conn
                    was_current = is_active and self.current_partner == peer_name
                    if is_active:
                        del self.active_sockets[peer_name]
                    if was_current:
                        self.current_partner = None
                if is_active and self.running:
                    message = f"[*] {peer_name} closed the chat connection."
                    if was_current:
                        message += " Returned to main prompt."
                    self.show_message(message)

    def _receive_file_stream(self, conn, sender, filename, filesize):
        save_path = os.path.join(self.download_dir, filename)
        # Avoid overwriting existing file silently by adding counter if needed
        base, ext = os.path.splitext(filename)
        counter = 1
        while os.path.exists(save_path):
            save_path = os.path.join(self.download_dir, f"{base}_{counter}{ext}")
            counter += 1

        final_name = os.path.basename(save_path)
        size_mb = filesize / (1024 * 1024)
        self.show_message(f"[*] Receiving file '{filename}' ({filesize} bytes / {size_mb:.2f} MB) from {sender}...")

        received = 0
        last_Milestone = -1
        success = False
        try:
            with open(save_path, "wb") as f:
                while received < filesize:
                    chunk = conn.recv(min(CHUNK_SIZE, filesize - received))
                    if not chunk:
                        raise ConnectionError("Connection lost mid-transfer")
                    f.write(chunk)
                    received += len(chunk)
                    pct = int((received * 100) / filesize) if filesize > 0 else 100
                    if pct >= last_Milestone + 25 and pct < 100:
                        last_Milestone = pct
                        self.show_message(f"[*] Receiving {filename} from {sender} ... {pct}%")
            success = True
            self.show_message(f"[*] File '{final_name}' from {sender} received (100% Done) -> saved to downloads/{final_name}")
        except Exception as e:
            self.show_message(f"[!] File transfer of '{filename}' failed/interrupted: {e}. Deleting partial file.")
        finally:
            if not success and os.path.exists(save_path):
                try:
                    os.remove(save_path)
                except OSError:
                    pass

    # -----------------------------------------------------------------------
    # 3. Outgoing Connections & File Sender Thread
    # -----------------------------------------------------------------------
    def ensure_chat_connection(self, target_name):
        with self.state_lock:
            existing = self.active_sockets.get(target_name)
            peer = self.peers.get(target_name)

        if existing is not None:
            return existing

        if peer is None:
            self.show_message(f"[!] Error: User '{target_name}' is not online.")
            return None

        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            sock.connect((peer.ip, peer.tcp_port))
            sock.settimeout(None)
            self.send_framed_hello(sock, self.name, self.tcp_port)
        except OSError as e:
            self.show_message(f"[!] Failed to connect to {target_name} ({peer.ip}:{peer.tcp_port}): {e}")
            with self.state_lock:
                self.peers.pop(target_name, None)
            return None

        with self.state_lock:
            self.active_sockets[target_name] = sock

        t = threading.Thread(target=self.tcp_connection_handler, args=(sock, (peer.ip, peer.tcp_port), target_name), daemon=True)
        t.start()
        return sock

    def start_file_transfer(self, filepath):
        with self.state_lock:
            partner = self.current_partner
            peer = self.peers.get(partner) if partner else None

        if not partner:
            self.show_message("[!] You must be in an active chat (/chat <user>) to send a file.")
            return
        if not peer:
            self.show_message(f"[!] Peer '{partner}' appears to be offline.")
            return
        if not os.path.isfile(filepath):
            self.show_message(f"[!] File not found: {filepath}")
            return

        t = threading.Thread(target=self._file_sender_worker, args=(peer, filepath), daemon=True)
        t.start()

    def _file_sender_worker(self, peer, filepath):
        filename = os.path.basename(filepath)
        filesize = os.path.getsize(filepath)
        size_str = f"{filesize / (1024*1024):.2f} MB" if filesize >= 1024 * 1024 else f"{filesize / 1024:.1f} KB"

        self.show_message(f"[*] Sending {filename} ({size_str}) to {peer.name} ... 0%")
        sock = None
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(10.0)
            sock.connect((peer.ip, peer.tcp_port))
            header = f"FILE|{self.name}|{filename}|{filesize}\n".encode("utf-8")
            sock.sendall(header)

            sent = 0
            last_milestone = 0
            with open(filepath, "rb") as f:
                while sent < filesize:
                    chunk = f.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    sock.sendall(chunk)
                    sent += len(chunk)
                    pct = int((sent * 100) / filesize) if filesize > 0 else 100
                    if pct >= last_milestone + 25 and pct < 100:
                        last_milestone = pct
                        self.show_message(f"[*] Sending {filename} ({size_str}) ... {pct}%")

            self.show_message(f"[*] Sending {filename} ({size_str}) ... 100%  Done.")
        except Exception as e:
            self.show_message(f"[!] Error sending file '{filename}' to {peer.name}: {e}")
        finally:
            if sock:
                try:
                    sock.close()
                except OSError:
                    pass

    # -----------------------------------------------------------------------
    # 4. Command Execution & Main Keyboard Loop
    # -----------------------------------------------------------------------
    def handle_input_line(self, line):
        line = line.strip()
        if not line:
            return True

        if line.startswith("/"):
            parts = line.split(maxsplit=1)
            cmd = parts[0].lower()
            arg = parts[1].strip() if len(parts) > 1 else ""

            if cmd == "/list":
                with self.state_lock:
                    peer_list = list(self.peers.values())
                if not peer_list:
                    self.show_message("  (No other users currently online)")
                else:
                    lines = []
                    for idx, p in enumerate(peer_list, 1):
                        unread = self.unread_counts.get(p.name, 0)
                        unread_tag = f"  [{unread} unread]" if unread > 0 else ""
                        lines.append(f"  {idx}. {p.name:<10} ({p.ip}:{p.tcp_port})  {p.status}{unread_tag}")
                    self.show_message("\n".join(lines))

            elif cmd == "/chat":
                if not arg:
                    self.show_message("[!] Usage: /chat <name|number>")
                    return True
                target_name = None
                with self.state_lock:
                    peer_list = list(self.peers.values())
                    if arg.isdigit():
                        idx = int(arg) - 1
                        if 0 <= idx < len(peer_list):
                            target_name = peer_list[idx].name
                    else:
                        for p in peer_list:
                            if p.name.lower() == arg.lower():
                                target_name = p.name
                                break
                        if target_name is None and arg in self.active_sockets:
                            target_name = arg

                if not target_name:
                    self.show_message(f"[!] User '{arg}' not found in online list. Use /list to check.")
                    return True

                sock = self.ensure_chat_connection(target_name)
                if sock:
                    with self.state_lock:
                        self.current_partner = target_name
                        peer = self.peers.get(target_name)
                        unread = self.unread_counts.pop(target_name, 0)
                        history = list(self.chat_history.get(target_name, []))
                    addr_info = f"{peer.ip}:{peer.tcp_port}" if peer else "connected"
                    self.show_message(f"[*] Connected to {target_name} ({addr_info})")
                    if unread > 0 and history:
                        self.show_message(f"--- Unread messages from {target_name} ({unread}) ---")
                        for h_line in history[-unread:]:
                            self.show_message(h_line)

            elif cmd == "/leave":
                with self.state_lock:
                    partner = self.current_partner
                    sock = self.active_sockets.pop(partner, None)
                    self.current_partner = None
                if sock is not None:
                    self.send_framed_bye(sock, self.name)
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass  # The peer may already have disconnected.
                    sock.close()
                if partner:
                    self.show_message(f"[*] Left chat with {partner}.")
                else:
                    self.show_message("[*] You are not currently in a chat.")

            elif cmd == "/send":
                if not arg:
                    self.show_message("[!] Usage: /send <filepath>")
                else:
                    self.start_file_transfer(arg)

            elif cmd == "/status":
                val = arg.lower()
                if val not in ("online", "away"):
                    self.show_message("[!] Usage: /status <online|away>")
                else:
                    self.status = val
                    self.show_message(f"[*] Status changed to {val}")

            elif cmd == "/help":
                help_text = (
                    "Available commands:\n"
                    "  /list                  Show online users with number, name, IP and status\n"
                    "  /chat <name|number>    Open a chat with the selected user (TCP connection)\n"
                    "  <any text>             Send a message to the current chat partner\n"
                    "  /send <file>           Send a file to the current chat partner\n"
                    "  /leave                 Close the current chat connection\n"
                    "  /status <online|away>  Change your status (sent via UDP)\n"
                    "  /help                  Show all commands\n"
                    "  /quit                  Exit the program"
                )
                self.show_message(help_text)

            elif cmd == "/quit":
                return False

            else:
                self.show_message(f"[!] Unknown command '{cmd}'. Type /help for available commands.")

        else:
            # Normal chat text
            with self.state_lock:
                partner = self.current_partner

            if not partner:
                self.show_message("[!] No active chat partner. Use /list and /chat <name|number> first.")
                return True

            sock = self.ensure_chat_connection(partner)
            if not sock:
                with self.state_lock:
                    if self.current_partner == partner:
                        self.current_partner = None
                return True

            try:
                self.send_framed_msg(sock, self.name, line)
                formatted = f"[{self.name}] {line}"
                with self.state_lock:
                    self.chat_history.setdefault(partner, []).append(formatted)
                self.show_message(formatted)
            except OSError as e:
                self.show_message(f"[!] Failed to send message to {partner}: {e}")
                with self.state_lock:
                    self.active_sockets.pop(partner, None)
                    if self.current_partner == partner:
                        self.current_partner = None

        return True

    def start_background_threads(self):
        threading.Thread(target=self.tcp_acceptor_loop, daemon=True).start()
        threading.Thread(target=self.udp_listener_loop, daemon=True).start()
        threading.Thread(target=self.udp_broadcaster_loop, daemon=True).start()

    def shutdown(self):
        self.running = False
        with self.state_lock:
            socks = list(self.active_sockets.values())
            self.active_sockets.clear()
        for s in socks:
            self.send_framed_bye(s, self.name)
            try:
                s.close()
            except OSError:
                pass

    def run_console(self):
        print(f"[*] Starting LAN Chat as '{self.name}'")
        print(f"[*] Listening on TCP port {self.tcp_port}")
        print(f"[*] Broadcasting presence on UDP port {self.udp_port} (target {self.bcast_ip})")
        print("[*] Type /help for commands, /quit to exit.")

        self.start_background_threads()
        old_settings = setup_terminal()

        sys.stdout.write(self.get_prompt())
        sys.stdout.flush()

        try:
            while self.running:
                ch = get_key()
                if ch is None:
                    continue

                line_to_process = None
                with self.screen_lock:
                    if ch in ("\r", "\n"):
                        line_to_process = self.buffer
                        self.buffer = ""
                        sys.stdout.write(CLEAR_LINE)
                        sys.stdout.write(self.get_prompt())
                    elif ch in ("\b", "\x7f"):
                        if self.buffer:
                            self.buffer = self.buffer[:-1]
                            sys.stdout.write("\b \b")
                    elif ch == "\x03":  # Ctrl+C
                        sys.stdout.write("\n")
                        break
                    elif ch.isprintable():
                        self.buffer += ch
                        sys.stdout.write(ch)
                    sys.stdout.flush()

                if line_to_process is not None:
                    keep_going = self.handle_input_line(line_to_process)
                    if not keep_going:
                        with self.screen_lock:
                            sys.stdout.write(CLEAR_LINE)
                        break
        finally:
            self.shutdown()
            restore_terminal(old_settings)
            print("[*] Bye!")


def parse_args():
    p = argparse.ArgumentParser(description="P2P LAN Chat & File Sharing (TCP + UDP)")
    p.add_argument("--name", required=True, help="Your display name on the LAN")
    p.add_argument("--port", type=int, default=5000, help="TCP listening port (default: 5000)")
    p.add_argument("--udp-port", type=int, default=UDP_PORT_DEFAULT, help="UDP broadcast port (default: 9999)")
    p.add_argument("--bcast", default="255.255.255.255", help="UDP broadcast address (use 127.255.255.255 for offline local test)")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    node = LANChatNode(
        name=args.name,
        tcp_port=args.port,
        udp_port=args.udp_port,
        bcast_ip=args.bcast,
    )
    node.run_console()
