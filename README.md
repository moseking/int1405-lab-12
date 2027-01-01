# INT1405 · Chương 12 — Distributed File System (NFS/HDFS) Simulator

[Bài tập lý thuyết](BTLec12/Lect12_BTLyThuyet.docx) · [Mã nguồn](BTLec12/Lab12/) · [Lab Report](BTLec12/reports/Lecture12_Lab_Report.docx) · [Hướng dẫn chi tiết](BTLec12/README.md) · [Vết demo](BTLec12/verification/demo.log) · [Xem 7 ảnh](#minh-chứng-thực-nghiệm)

## A. Thông tin học phần và sinh viên

| Nội dung | Thông tin |
|---|---|
| Trường | Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| Khoa | Công nghệ Thông tin 2 |
| Học phần | INT1405 Hệ thống Phân tán |
| Học kỳ và nhóm lớp | Học kỳ 1, năm học 2026–2027 · Nhóm 2 |
| Họ và tên | Lương Thị Như Huỳnh |
| Mã sinh viên | N23DCCN096 |
| Email trường | n23dccn096@student.ptithcm.edu.vn |

## B. Bài tập chương 12

Mô phỏng tra cứu tệp bằng File Handle, kiểm tra độ mới của cache và phục hồi bản sao khi DataNode gặp lỗi. Đối chiếu nội dung đọc lại với dữ liệu ban đầu.

### Yêu cầu được giao

> Socket-based VFS/Metadata Server and 3 Clients implementing NFS file handles, Close-to-Open TTL, and HDFS 2x chunks.

> Server & client source code, RPC interaction console trace, design report.

**Công nghệ theo đề** — Python, Java, or Go (Sockets).

Ba Client ↔ TCP ↔ VFS và Metadata Server → ba DataNode. Một server và ba client chạy trong bốn tiến trình riêng. LOOKUP ánh xạ đường dẫn ảo tới UUID. Client dùng mã này để tham chiếu tệp mà không cần biết cấu trúc nội bộ. VFS tra bảng metadata để xác định đúng tệp và kiểm tra trạng thái mở.

Ba DataNode là ba thư mục lưu tệp. Xem [dữ liệu mẫu và metadata](BTLec12/Lab12/storage/demo-verified/), [vết NFS](BTLec12/verification/demo-nfs.log) và [vết HDFS](BTLec12/verification/demo-hdfs.log).

### Cài đặt trên Windows

Dùng Python 3.11 trở lên và PowerShell. Các lệnh đã được thử với Python 3.14.3. Chương trình chỉ dùng thư viện chuẩn của Python.

Tải mã nguồn bằng Git và chuyển vào thư mục gốc của repo. Nếu đã giải nén mã nguồn, mở PowerShell tại thư mục chứa README này và bỏ qua khối đầu.

~~~powershell
git clone https://github.com/moseking/int1405-lab-12.git
Set-Location .\int1405-lab-12
~~~

Từ thư mục gốc của repo, chạy lần lượt các khối sau trong cùng cửa sổ PowerShell.

~~~powershell
Set-Location -LiteralPath .\BTLec12\Lab12
~~~

### Chạy chương trình

~~~powershell
python -B -m app.main demo --logs run
~~~

### Kiểm thử

~~~powershell
python -B -m unittest discover -s tests/unit -v
python -B -m unittest discover -s tests/integration -v
~~~

Bộ kiểm thử có **30/30 ca đạt**. [Kiểm thử đơn vị](BTLec12/verification/unit.log) · [Kiểm thử tích hợp](BTLec12/verification/integration.log)

### Tiêu chí và minh chứng

| Tiêu chí | Trọng số | Yêu cầu của đề | Bằng chứng |
|---|---:|---|---|
| NFS File Handle & RPC VFS Lookup Implementation | 30% | Opaque file handle generation and VFS path lookup table. | LOOKUP trả UUID cho /docs/file.txt. Ba client trao đổi qua TCP với cùng server. |
| Close-to-Open Caching & TTL Attribute Validation | 30% | Client caching with mtime TTL expiration and cache invalidation. | mtime đổi từ 17000000 lên 17000050 làm mất hiệu lực cache. Lần kiểm tra tiếp theo giữ cache. |
| HDFS Chunk Slicing & Replication Recovery | 25% | 2x chunk replication across simulated DataNodes and failure recovery. | Ba chunk 8, 8 và 5 byte. Khôi phục 104 và 105, ghép đúng 21 byte trên hai nút sống. |
| Code Quality, Documentation & Design Report | 15% | Clean socket architecture, trace logs, and concise report. | Log từng phía và phép kiểm tra SHA-256 cho thấy dữ liệu thực trên đĩa. |

### Giới hạn

Cache vẫn có thể cũ trong TTL. Các DataNode là thư mục trên cùng một máy. Phục hồi cần ít nhất một nguồn đúng và đủ nút đích. Metadata NFS nằm trong RAM, chưa có nhất quán POSIX nghiêm ngặt.

Trong bản nộp, trường storage ở dòng đầu log máy chủ đã được rút gọn để tránh công khai đường dẫn máy cá nhân. Các bản ghi RPC được giữ nguyên.

### Minh chứng thực nghiệm

#### Truy cập và cập nhật tệp

![Ba client kết nối máy chủ](BTLec12/verification/powershell.png)

**Hình 1.** Ba client kết nối qua TCP. Phiên chạy lần lượt kiểm tra cập nhật tệp và xử lý sự cố DataNode.

![Kiểm tra bộ nhớ đệm NFS](BTLec12/Lab12/screenshots/demo-nfs.png)

**Hình 2.** Client_3 mở lại tệp và đọc dữ liệu mới. Khi TTL hết, Client_1 thấy mtime thay đổi nên tải lại nội dung.

#### Phục hồi sau sự cố DataNode

![Khôi phục bản sao HDFS](BTLec12/Lab12/screenshots/demo-hdfs.png)

**Hình 3.** Khi DataNode_2 dừng, hệ thống sao chép lại chunk 104 và 105 để mỗi chunk có hai bản.

![Đối chiếu dữ liệu trên đĩa](BTLec12/Lab12/screenshots/replica-check.png)

**Hình 4.** Các bản sao của cùng một chunk trên hai DataNode có cùng mã SHA-256.

![Ghép tệp sau phục hồi](BTLec12/verification/trace.png)

**Hình 5.** Ba chunk dài 8, 8 và 5 byte ghép lại thành tệp gốc 21 byte. Hệ số sao chép trở về 2.

#### Kiểm thử tự động

![Kiểm thử đơn vị hệ thống tệp](BTLec12/Lab12/screenshots/unit-tests.png)

**Hình 6.** Cả 23 ca đơn vị đều đạt, gồm kiểm tra cache, RPC và sao chép dữ liệu.

![Kiểm thử tích hợp hệ thống tệp](BTLec12/Lab12/screenshots/integration-tests.png)

**Hình 7.** Bảy ca qua TCP đều đạt, bao gồm tra cứu handle, kiểm tra TTL và phục hồi bản sao.
