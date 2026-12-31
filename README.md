# toolReadJson Web

Ứng dụng FastAPI lấy dữ liệu từ API, phân loại case, lọc kết quả và xuất Excel.

## Chuyển sang máy Windows x64

1. Giải nén toàn bộ ZIP vào thư mục có quyền ghi, ví dụ `C:\Tools\toolReadJson`. Máy đích dùng Python và thư viện trong thư mục `runtime`.
2. Bản `toolReadJson-win-x64-private.zip` đã có `config.json` và `ofc_cd`. Với bản `toolReadJson-win-x64.zip`, chép riêng hai mục này cạnh `Start.cmd`. Giữ cấu trúc `ofc_cd/test/<office>.txt` và `ofc_cd/stg/<office>.txt`.
3. Chạy `Start.cmd`. Trình duyệt mặc định tự mở khi máy chủ sẵn sàng. Giữ cửa sổ lệnh mở trong khi dùng. Nhấn Ctrl+C để dừng.

Nếu thấy `Ready` mà chưa thấy trình duyệt, mở [giao diện](http://127.0.0.1:8000/) trên cùng máy. Nếu thấy `Startup failed`, xem lỗi trong cửa sổ lệnh và `startup.log` cạnh `Start.cmd`. Nếu cổng 8000 đang bận, kiểm tra cửa sổ đã mở trước đó.

**Bản private chứa dữ liệu khách hàng và có thể chứa token.** ZIP không mã hóa. Chỉ chuyển qua kênh bảo mật tới máy được phép sử dụng dữ liệu này. Cả hai bản đều bắt đầu với lịch sử trống.

Để lấy dữ liệu mới, máy cần truy cập được API nguồn. Nếu `bearertoken.username` và `bearertoken.password` trống, khi token hết hạn cần thiết lập lại thông tin đăng nhập và API key cần thiết trên máy mới. Biến môi trường và Windows Credential Manager không đi kèm ZIP. Xem tên biến trong `Code/secret_provider.py`.

## Sửa code trực tiếp sau khi giải nén

Mở thư mục chứa `Start.cmd` trong VS Code. Nếu cần chọn Python interpreter, chọn `runtime\python.exe`.

- Giao diện nằm trong `webui/index.html` và `webui/styles.css`. Lưu rồi nhấn Ctrl+F5 trong trình duyệt.
- API nằm trong `app_web.py`. Logic xử lý dữ liệu nằm trong `Code/`, `web_filter.py` và `web_case_search.py`. Sau khi các batch kết thúc, dừng bằng Ctrl+C rồi chạy lại `Start.cmd` để nạp code Python mới.

Không cần build lại để chạy các sửa đổi trên máy này. Muốn cập nhật bản phân phối, chép các file mã nguồn đã sửa về project gốc rồi build lại. Nếu thêm thư viện, bổ sung vào `requirements.txt` và cài trong môi trường build trước khi đóng gói.

## Chạy từ mã nguồn

Dùng PowerShell tại thư mục gốc với Python 3.12 x64. Nếu đã có `.venv` thì bỏ qua dòng đầu. Đặt cấu hình và danh sách office tại thư mục gốc như bước 2 ở trên.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m uvicorn app_web:app --host 127.0.0.1 --port 8000
```

## Tạo lại ZIP sau khi sửa code

Chạy trên máy nguồn với Python 3.12 x64 cho Windows. Chỉ cần cài phụ thuộc build nếu môi trường chưa có đủ gói.

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-build.txt
# Bản không kèm cấu hình
.\.venv\Scripts\python.exe deploy\build_portable.py
# Bản nội bộ có cấu hình và danh sách office
.\.venv\Scripts\python.exe deploy\build_portable.py --include-config
```

Mỗi lệnh build chỉ thay thế ZIP tương ứng trong `dist`. Danh sách phiên bản đã đóng gói nằm trong `runtime/versions.txt` của ZIP.

## Kiểm tra

```powershell
.\.venv\Scripts\python.exe -B -m unittest discover -s tests
node --test tests/test_batch_polling.cjs
```

Node.js chỉ dùng cho test JavaScript. Xem [hướng dẫn web](WEB_README.md) về API, tìm case, quản lý batch và chạy trên LAN.
