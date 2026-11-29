import socket
import tempfile
import unittest
import os

from lanchat import LANChatNode


class LeaveTests(unittest.TestCase):
    def setUp(self):
        with tempfile.TemporaryDirectory() as folder:
            previous = os.getcwd()
            os.chdir(folder)
            try:
                self.node = LANChatNode("Alice", no_raw_ui=True)
            finally:
                os.chdir(previous)
        self.messages = []
        self.node.show_message = self.messages.append
        self.node.current_partner = "Bob"
        self.local, self.remote = socket.socketpair()
        self.addCleanup(self.local.close)
        self.addCleanup(self.remote.close)
        self.remote.settimeout(1)
        self.node.active_sockets["Bob"] = self.local

    def test_leave_sends_bye_and_closes_socket(self):
        self.node.handle_input_line("/leave")
        with self.remote.makefile("rb") as stream:
            self.assertEqual(stream.readline(), b"BYE|Alice\n")
            self.assertEqual(stream.read(1), b"")
        self.assertIsNone(self.node.current_partner)
        self.assertNotIn("Bob", self.node.active_sockets)

    def test_old_receiver_cannot_clear_reconnected_chat(self):
        stale, peer = socket.socketpair()
        with stale, peer:
            peer.sendall(b"BYE|Bob\n")
            self.node.tcp_connection_handler(stale, ("127.0.0.1", 0), "Bob")
        self.assertIs(self.node.active_sockets["Bob"], self.local)
        self.assertEqual(self.node.current_partner, "Bob")
        self.assertEqual(self.messages, [])
