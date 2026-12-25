# LAN Chat & File Sharing (TCP & UDP)

Đồ án 1 Mạng máy tính - 25C04 (HCMUS). Ứng dụng nhắn tin và gửi file ngang hàng (P2P) qua mạng LAN/VPN trên terminal bằng thư viện Socket của Python.

* **Thành viên nhóm:**
  * Nguyễn Đoàn Công Hiếu (`25127330`)
  * Nguyễn Anh Quang Tiến (`25127518`)
  * Đỗ Nhật Minh (`21127355`)
* **Video demo:** https://youtu.be/RolQb8Xv6SA

## 1. Cài đặt (Install)

* Yêu cầu **Python 3.8+** (chạy được trên Windows, Linux, macOS).
* Chỉ dùng thư viện chuẩn của Python (`socket`, `threading`, `os`, `sys`, `time`, `argparse`), không cần cài thêm thư viện ngoài.
* **Lưu ý trên Windows:** Lần đầu chạy nếu Windows Firewall hỏi quyền truy cập mạng cho `Python`, chọn **Allow access** (cả Private và Public) để máy khác tìm thấy qua UDP Broadcast.

## 2. Cách chạy (Run)

Mở terminal tại thư mục chứa `lanchat.py` và chạy lệnh:

```bash
python lanchat.py --name <tên> --port <Cổng_TCP>
```

* **Chạy trên 2 máy cùng mạng LAN / Wi-Fi:**
  ```bash
  # Máy 1:
  python lanchat.py --name Hieu --port 5000

  # Máy 2:
  python lanchat.py --name Minh --port 5000
  ```

* **Chạy qua Radmin VPN (truyền thêm địa chỉ broadcast của mạng VPN qua `--bcast`):**
  ```bash
  # Máy 1 (10.44.97.235):
  python lanchat.py --name Hieu --port 5000 --bcast 10.44.97.255

  # Máy 2 (10.44.97.177):
  python lanchat.py --name Minh --port 5000 --bcast 10.44.97.255
  ```

* **Chạy thử nhiều tài khoản trên 1 máy (dùng khác cổng `--port`):**
  ```bash
  python lanchat.py --name Hieu --port 5001
  python lanchat.py --name Tien --port 5002
  ```
  *(Nếu tắt Wi-Fi/mạng, thêm `--bcast 127.255.255.255` để broadcast nội bộ trong máy).*

## 3. Các lệnh hỗ trợ

| Lệnh | Mô tả |
| :--- | :--- |
| `/list` | Xem danh sách người dùng đang online (IP, port, trạng thái). |
| `/chat <name\|number>` | Mở kết nối TCP và nhắn tin với `<name>` hoặc số thứ tự trong `/list` (tự hiện tin nhắn chưa đọc nếu có). |
| `/send <đường_dẫn_file>` | Gửi file cho người đang chat (chạy luồng riêng, không làm đứng chat). File nhận về lưu trong thư mục `downloads/`. |
| `/status <online\|away>` | Đổi trạng thái hiển thị (cập nhật qua UDP). |
| `/leave` | Thoát khỏi cuộc trò chuyện hiện tại. |
| `/help` | Xem hướng dẫn các lệnh. |
| `/quit` | Thoát chương trình. |

## 4. Các bước kiểm thử nhanh (Test)

1. Bật chương trình trên 2 máy, đợi khoảng 3 giây rồi gõ `/list` để kiểm tra hai máy đã tự nhận diện nhau qua UDP port `9999` chưa.
2. Dùng `/chat <name>` để nhắn tin qua lại; thử gửi tin khi máy kia chưa mở `/chat` để kiểm tra bộ đếm tin nhắn chưa đọc (`unread`) và gõ dở chữ khi nhận tin để kiểm tra không bị đè dòng.
3. Gõ `/send <tên_file>` để gửi file, trong lúc `%` đang chạy thử nhắn vài câu chat bình thường, sau đó mở thư mục `downloads/` kiểm tra file nhận được.
4. Thử đổi `/status away`, `/status online` rồi `/list` lại ở máy bên kia; cuối cùng thử `/leave`, `/quit` hoặc tắt đột ngột bằng `Ctrl + C` (máy còn lại tự xóa sau 10 giây timeout).