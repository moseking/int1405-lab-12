# Lab 12 – Distributed File System (NFS / HDFS Protocol) Simulator

Lab mô phỏng **NFS File Handle, VFS Lookup, RPC và Close-to-Open**, cùng **HDFS chunk slicing, sao chép và phục hồi replica**. Slide 38 mô tả yêu cầu và slide 39 cho trace mẫu cùng rubric.

## Kiến trúc và mã nguồn

| Lớp | Trách nhiệm |
| --- | --- |
| app/server | Một tiến trình TCP đa luồng, giữ VFS và metadata NFS, điều phối thao tác HDFS |
| app/client | Mỗi tiến trình có một kết nối TCP và cache riêng |
| app/hdfs | Chia dữ liệu nhị phân, SHA-256, ghi replica và manifest JSON, phục hồi |
| app/common | Cấu hình, cấu trúc dữ liệu, framing và log |
| app/main.py, tools | CLI, demo tiến trình thật và điều phối tiến trình |
| tests/unit, tests/integration | Test thành phần và test TCP với một server, ba client |
| storage, logs, screenshots | Thư mục DataNode, log thực thi và ảnh minh chứng |

**NFS.** Client → TCP → VFS → metadata/file content → client cache. Server giữ ánh xạ đường dẫn và UUID trong RAM. Một phản hồi OPEN chứa cùng lúc thuộc tính và nội dung. READ ưu tiên cache còn TTL. Khi hết hạn, client gọi GETATTR và so mtime. Nếu đổi thì hủy cache và gọi READ lấy snapshot mới. Lab dùng **write-through**. WRITE cập nhật nội dung và mtime tại server trước khi trả lời. CLOSE chỉ kết thúc phiên mở. Client khác có thể thấy thay đổi qua OPEN ngay trước CLOSE. Client đang giữ cache có thể đọc bản cũ trong TTL, nhưng mở lại sẽ nhận snapshot mới. Đồng hồ TTL dùng time.monotonic. Mtime thường dùng time.time_ns với giá trị tăng đơn điệu cho từng tệp.

**HDFS.** Client đọc tệp nhị phân cục bộ và chuyển dữ liệu cho server qua TCP. Server chia chunk (block cuối có thể ngắn), tính SHA-256 và ghi hai tệp replica mặc định vào hai thư mục DataNode khác nhau. Metadata JSON lưu ID, kích thước, checksum, vị trí và trạng thái DataNode. Khi đánh dấu lỗi, server đếm các bản còn đọc được, sao chép từ bản đúng checksum, xác minh bản ghi mới và cập nhật metadata. Tệp HDFS được đọc lại bằng cách nối các chunk theo đúng thứ tự. Tệp replica ở thư mục offline vẫn tồn tại trên ổ đĩa mô phỏng, nhưng bị loại khỏi danh sách replica khả dụng.

RPC có tiền tố độ dài 4 byte big-endian, JSON UTF-8, request ID và Base64 cho phần nhị phân. Các RPC NFS là LOOKUP, OPEN, READ, WRITE, CLOSE, GETATTR. Các RPC HDFS là HDFS_PUT, HDFS_STAT, HDFS_GET, HDFS_FAIL và HDFS_RECOVER. Log JSON của từng tiến trình ghi request, response, kết quả cache và phục hồi. Nội dung nhị phân không xuất hiện trong log RPC.

## Cài đặt trên Windows PowerShell

Cần Python 3.11 trở lên. Lab dùng thư viện chuẩn.

~~~powershell
# Mở PowerShell tại BTLec12/Lab12
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
~~~

## Demo tự động NFS và HDFS

~~~powershell
.\.venv\Scripts\python.exe -B -m app.main demo
~~~

Một lệnh chạy một Server và ba Client độc lập, sau đó đóng các tiến trình. Nó dùng cổng loopback tự cấp, thư mục dữ liệu tạm, TTL 0,4 s, chunk size 8 byte, UUID thật, mtime demo bắt đầu tại 17000000 và bước tăng 50 khi ghi. Chunk demo bắt đầu ở ID 104. Các tham số này giúp tái hiện slide 39. Nếu dùng riêng chế độ demo-nfs hoặc demo-hdfs, chương trình chỉ chạy phần đã chọn. Dùng thư mục log khác để giữ log bàn giao.

~~~powershell
.\.venv\Scripts\python.exe -B -m app.main demo-nfs --logs .\logs-rerun-nfs
.\.venv\Scripts\python.exe -B -m app.main demo-hdfs --logs .\logs-rerun-hdfs --storage .\storage\demo-rerun
~~~

Mặc định demo xóa thư mục dữ liệu tạm khi kết thúc và làm mới các log demo trong logs/. Nếu truyền --storage, chọn một thư mục mới hoặc trống. Ví dụ HDFS giữ manifest và các replica thật để người học kiểm tra sau demo. Các tệp server và client cùng thư mục --logs được ghi lại cho mỗi lần chạy ở đó.

### Kiểm tra replica đã lưu

Lần chạy bàn giao dùng --storage .\storage\demo-verified và --logs .\logs. [Manifest](storage/demo-verified/metadata.json) lưu ba chunk 104–106 của example.bin. Mỗi thư mục datanode_1 và datanode_3 có đủ 8 + 8 + 5 byte. Hai tệp cũ trong datanode_2 vẫn còn trên đĩa nhưng nút đã offline và không được tính. Không chạy lại demo vào kho đã có dữ liệu. Dùng lệnh demo-hdfs bên trên với một đường dẫn mới.

Từ Lab12, kiểm tra hai vị trí khác nhau còn online và đối chiếu mã băm của từng tệp với manifest bằng PowerShell.

~~~powershell
$store = '.\storage\demo-verified'
$manifest = Get-Content -Raw -LiteralPath "$store\metadata.json" | ConvertFrom-Json
foreach ($chunk in $manifest.files.'example.bin') {
    if (($chunk.nodes | Sort-Object -Unique).Count -ne 2) { throw 'Replica count' }
    foreach ($node in $chunk.nodes) {
        if ($node -notin $manifest.online) { throw 'Offline replica' }
        $file = Join-Path $store ('{0}\chunk_{1:D6}.bin' -f $node.ToLowerInvariant(), [int]$chunk.chunk_id)
        $hash = (Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash
        if ($hash -ne $chunk.checksum) { throw "Checksum mismatch $file" }
        "$file  $hash"
    }
}
~~~

Xem [sáu giá trị SHA-256](logs/replica-check.log) và [ảnh kiểm tra](screenshots/replica-check.png). HDFS_FAIL lưu trạng thái nút và loại vị trí offline cùng lúc. Nếu khâu sao chép bị ngắt, có thể mở lại kho với cùng cấu hình rồi gọi hrecover để hoàn tất. Lệnh hstat đọc metadata, còn hrecover kiểm tra các tệp vật lý.

## Chạy một Server và ba Client thủ công

Ở PowerShell thứ nhất, đứng trong thư mục Lab12 và chạy:

~~~powershell
.\.venv\Scripts\python.exe -B -m app.main server --port 9012 --storage .\storage
~~~

Tại ba PowerShell khác cùng thư mục, chạy một lệnh tương ứng trong mỗi cửa sổ:

~~~powershell
.\.venv\Scripts\python.exe -B -m app.main client --port 9012 --name CLIENT_1 --ttl 1
.\.venv\Scripts\python.exe -B -m app.main client --port 9012 --name CLIENT_2 --ttl 1
.\.venv\Scripts\python.exe -B -m app.main client --port 9012 --name CLIENT_3 --ttl 1
~~~

Gõ các lệnh bên dưới vào console Client. Thay HANDLE bằng UUID nhận được từ LOOKUP. CLIENT_1 thực hiện LOOKUP và OPEN, CLIENT_2 thực hiện OPEN, WRITE, CLOSE. CLIENT_1 READ sau thời gian TTL. CLIENT_3 có thể OPEN cùng handle để nhận snapshot mới ngay lúc mở. Gõ quit ở Client và dùng Ctrl+C ở Server khi xong.

~~~text
lookup /docs/file.txt
open HANDLE
read HANDLE
getattr HANDLE
write HANDLE "updated content"
close HANDLE
~~~

Để thử HDFS thủ công, tạo một tệp nhị phân cục bộ và các lệnh sau gửi từ bất kỳ Client nào. Client đọc đầu vào hoặc lưu đầu ra trên máy cục bộ. Với đường dẫn có khoảng trắng, đặt đường dẫn trong dấu ngoặc kép. hget kèm đường dẫn sẽ tạo tệp mới.

~~~text
hput example.bin sample.bin
hstat example.bin
hfail DataNode_2
hstat example.bin
hget example.bin restored.bin
hrecover
~~~

Tùy chọn server gồm --host (IPv4 loopback), --port, --chunk-size (mặc định 128 byte), --replication (mặc định 2, từ 1 đến 3), --storage. Trong một thư mục đã có metadata, server yêu cầu giữ nguyên chunk size và replication factor. Tùy chọn client --ttl quy định TTL theo giây, mặc định 1 s. Cấu hình mặc định nằm trong app/common/config.py.

## Kiểm thử và minh chứng

~~~powershell
.\.venv\Scripts\python.exe -B -m unittest discover -s tests/unit -v
.\.venv\Scripts\python.exe -B -m unittest discover -s tests/integration -v
~~~

Demo mặc định ghi demo.log, demo-nfs.log, demo-hdfs.log và log JSON của Server cùng ba Client. Ở demo NFS, xem cache_hit, ttl_expired, GETATTR, cache_invalidated và fetched_latest trong client_1.log. Ở demo HDFS, server.log ghi file_sliced, chunk_stored, datanode_failed, under_replicated, replica_copied và replication_status. SHA-256 cung cấp bằng chứng tính toàn vẹn của replica. Ảnh trong screenshots/ chụp từ log thật bằng trình render chạy nền.

Kết quả trên môi trường ảo Windows là **30 PASS, 0 FAIL, 0 SKIP** gồm [23 unit test](logs/unit-tests.log) và [7 integration test](logs/integration-tests.log). Xem [ảnh NFS](screenshots/demo-nfs.png), [ảnh HDFS](screenshots/demo-hdfs.png), [ảnh Unit](screenshots/unit-tests.png) và [ảnh Integration](screenshots/integration-tests.png).

## Giới hạn

Đây là mô phỏng loopback, dùng giao thức JSON riêng, không triển khai ONC RPC/XDR hoặc giao thức Hadoop. Nhãn client dùng theo dõi, chưa có xác thực hay mã hóa đường truyền. VFS và cache NFS nằm trong RAM, restart server tạo file mẫu và handle mới. Trong cửa sổ TTL, client có thể đọc bản cũ. WRITE ghi toàn bộ tệp và không cung cấp strict POSIX hoặc khóa ứng dụng. HDFS lưu manifest và replica trên một máy. Lỗi DataNode được kích hoạt bằng lệnh, không mô phỏng heartbeat, nút trở lại hoặc lỗi nhiều máy vật lý. Giới hạn mỗi tệp 512 KiB và 1.024 chunk để giữ demo gọn. Nếu mất mọi bản sao hợp lệ, chương trình báo thiếu replica và ngừng đọc tệp đó.
