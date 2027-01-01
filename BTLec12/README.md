# Lecture 12 – Distributed File Systems

**Attendance · Lab 12**

[Lab Report theo rubric](reports/Lecture12_Lab_Report.docx) · [Vết chạy](verification/demo.log) · [Ảnh PowerShell](verification/powershell.png)

Mô phỏng tra cứu tệp bằng File Handle, kiểm tra độ mới của cache và phục hồi bản sao khi DataNode gặp lỗi. Đối chiếu nội dung đọc lại với dữ liệu ban đầu.

Ba Client ↔ TCP ↔ VFS và Metadata Server → ba DataNode. Một server và ba client chạy trong bốn tiến trình riêng. LOOKUP ánh xạ đường dẫn ảo tới UUID. Client dùng mã này để tham chiếu tệp mà không cần biết cấu trúc nội bộ. VFS tra bảng metadata để xác định đúng tệp và kiểm tra trạng thái mở.

[Hướng dẫn chi tiết](Lab12/README.md). Đối chiếu [vết máy chủ](verification/server.log), [cache của client](verification/client_1.log) và [phục hồi HDFS](verification/demo-hdfs.log).

## Chạy nhanh và kiểm tra

Mở PowerShell mới tại thư mục BTLec12. Dùng Python 3.11 trở lên. Dùng thư viện chuẩn.

~~~powershell
Set-Location .\Lab12
python -B -m app.main demo --logs run
python -B -m unittest discover -s tests/unit -v
python -B -m unittest discover -s tests/integration -v
~~~

**Kết quả đã kiểm tra** trên Windows 11 với Python 3.14.3 là 30/30 ca đạt. Xem [đơn vị](verification/unit.log) và [tích hợp](verification/integration.log).

- **Handle và RPC (30%)** — LOOKUP trả UUID cho /docs/file.txt. Ba client trao đổi qua TCP với cùng server.
- **Cache và TTL (30%)** — mtime đổi từ 17000000 lên 17000050 làm mất hiệu lực cache. Lần kiểm tra tiếp theo giữ cache.
- **Sao chép (25%)** — Ba chunk 8, 8 và 5 byte. Khôi phục 104 và 105, ghép đúng 21 byte trên hai nút sống.
- **Thiết kế (15%)** — Log từng phía và phép kiểm tra SHA-256 cho thấy dữ liệu thực trên đĩa.

## Giới hạn của demo

Cache vẫn có thể cũ trong TTL. Các DataNode là thư mục trên cùng một máy. Phục hồi cần ít nhất một nguồn đúng và đủ nút đích. Metadata NFS nằm trong RAM, chưa có nhất quán POSIX nghiêm ngặt.

Các ví dụ bên dưới dùng cửa sổ PowerShell mới tại thư mục được chỉ định. Thư mục verification lưu lần chạy theo bảng chấm. Các log cũ được giữ để đối chiếu.

Bài tập lý thuyết nằm trong Lect12_BTLyThuyet.docx. Phần thực hành **Distributed File System (NFS / HDFS Protocol) Simulator** nằm trong Lab12 và được mô tả trong reports/Lecture12_Lab_Report.docx.

- [Hướng dẫn cài đặt, chạy và kiểm thử](Lab12/README.md)
- [Log demo kết hợp](Lab12/logs/demo.log), [ảnh minh chứng](Lab12/screenshots/) và [kho replica đã kiểm tra](Lab12/storage/demo-verified/)
- [Unit tests](Lab12/logs/unit-tests.log) và [Integration tests](Lab12/logs/integration-tests.log)

Đề bài và rubric thực hành nằm ở slide 38–39, tương ứng trang 44–45 của PDF Lecture 12 (Lect12_distributed_file_systems.pdf).
