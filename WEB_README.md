# toolReadJson Web

## Run

```powershell
pip install -r requirements-web.txt
uvicorn app_web:app --host 127.0.0.1 --port 8000 --reload
```

Open:

```
http://127.0.0.1:8000
```

## LAN via nginx on Windows

One-line start from the repo root:

```powershell
powershell -ExecutionPolicy Bypass -File .\deploy\start_public.ps1
```

What it does:

- starts or reuses the backend on `127.0.0.1:8000`
- runs `nginx -t`, then starts or reloads `nginx`
- checks `http://127.0.0.1:8000/healthz` and `http://127.0.0.1/healthz`
- prints local and LAN URLs for quick sharing
- does not change Windows Firewall, router settings, or any network policy

Optional flags:

```powershell
powershell -ExecutionPolicy Bypass -File .\deploy\start_public.ps1 -Restart
powershell -ExecutionPolicy Bypass -File .\deploy\start_public.ps1 -NginxRoot C:\path\to\nginx
```

This repo also includes:

- `deploy/start_web_prod.ps1`: start FastAPI backend on `127.0.0.1:8000`
- `deploy/stop_web_prod.ps1`: stop the backend using saved PID
- `deploy/start_public.ps1`: wrapper to start backend + nginx for LAN testing
- `deploy/nginx/toolreadjson.windows.conf`: reverse-proxy server block for `nginx`

Typical flow:

```powershell
cd C:\Users\hung.pn\Desktop\Code\toolReadJson
powershell -ExecutionPolicy Bypass -File .\deploy\start_public.ps1
```

If you prefer the old manual flow, keep `nginx` port `80` pointed to `http://127.0.0.1:8000` and run:

```powershell
cd C:\Users\hung.pn\Desktop\Code\toolReadJson
.\deploy\start_web_prod.ps1

cd C:\Users\hung.pn\Downloads\nginx-1.29.4\nginx-1.29.4
.\nginx.exe -t
.\nginx.exe -s reload
```

Quick checks:

- `http://127.0.0.1/`
- `http://127.0.0.1/healthz`

Stop only the backend:

```powershell
cd C:\Users\hung.pn\Desktop\Code\toolReadJson
.\deploy\stop_web_prod.ps1
```

To expose it outside your machine, you still need:
This LAN-only setup does not try to expose the app to the Internet.

Notes:

- `start_public.ps1` does not open Windows Firewall, create rules, or change any network policy.
- The user running `start_public.ps1` still needs write access to the `nginx` root, especially its `logs` folder and `nginx.pid`.
- Users should be on the same local network to access the printed `LAN URL`.

## API quick check

- `GET /api/v1/meta/options`
- `POST /api/v1/jobs`
- `GET /api/v1/jobs` — all active batches plus recent terminal batches, queue positions and summary
- `POST /api/v1/jobs/{job_id}/cancel` — cancel pending or request cooperative stop
- `POST /api/v1/jobs/{job_id}/retry` — enqueue a new copy of a failed/canceled batch
- `GET /api/v1/jobs/{job_id}`
- `GET /api/v1/jobs/{job_id}/logs`
- `GET /api/v1/jobs/{job_id}/logs/download` — download all persisted logs
- `GET /api/v1/jobs/{job_id}/sheets`
- `GET /api/v1/jobs/{job_id}/results?sheet=single_case&page=1&page_size=100`
- `POST /api/v1/jobs/{job_id}/exports`
- `GET /api/v1/jobs/{job_id}/exports/{export_id}`
- `GET /api/v1/jobs/{job_id}/exports/{export_id}/download`
- `GET /api/v1/history`

## Notes

- The web page lives in `webui/index.html`; its styles are in `webui/styles.css`, served at `/static/styles.css`.

- Web backend runs jobs in background queue (single worker).
- Job execution bridges to existing `Code/process.py` pipeline.
- `config.json` runtime block controls async throttle behavior.
- Job/history is persisted in `web_state.db` (SQLite).
- Result tables are cached to `artifacts/<job_id>/*.parquet` for faster query.
- The default sheet for inspection and filtering is `all_cases`, which contains unique source rows and `CASE_*` flags. **All Sheets (bao gồm dòng trùng)** adds the rows from every sheet, including repeated rows across case categories. Older jobs without `all_cases` default to the first available physical sheet.
- Retention cleanup removes terminal jobs older than 7 days from DB and cache.
- Web jobs skip immediate Excel write; Excel is generated on-demand via export API.
- Secrets can be sourced from keyring/env vars using `Code/secret_provider.py`.

## Tìm Case Test

Mở job đã hoàn tất từ Lịch Sử, chọn tab **Tìm Case Test**, rồi chọn sheet
(mặc định `all_cases`), chọn checkbox các loại cần có từ `SUBPROCESS`
(ví dụ `FRT, MRI, DND`) và số case (ví dụ `3` = 3 bộ đủ cả ba loại).

- Mỗi bộ lấy đúng 1 dòng đại diện cho mỗi loại, giữ nguyên các cột dữ liệu gốc.
- Ưu tiên bộ cùng `INV_NO + BL_SRC_NO`, tiếp theo cùng BL với nhiều INV,
  cuối cùng bổ sung loại còn thiếu từ BL khác. Mỗi BL chỉ được dùng trong một bộ.
- Các loại khớp chính xác sau khi bỏ khoảng trắng và chuẩn hóa hoa/thường;
  không tự đổi `DND` thành `DMT` hay `TPB` thành `TBP`.
- Checkbox lấy toàn bộ giá trị `SUBPROCESS` duy nhất của sheet đang chọn,
  bỏ giá trị rỗng/null và không giới hạn ở trang kết quả đang xem.
  Danh sách được tải lại khi đổi job hoặc sheet; loại đã chọn được giữ nếu còn tồn tại.
- Có thể nhập biểu thức điều kiện giống Raw Filter, hoặc bấm **Lấy từ Lọc Case**
  để sao chép sheet, filter và Group condition đang áp dụng.
  Đây là bản sao tại thời điểm bấm; thay đổi tab Lọc Case sau đó cần sao chép lại.
  Điều kiện áp trước khi tìm bộ; dòng thiếu INV/BL không được dùng để ghép.
- Chỉ trả về bộ hoàn chỉnh. Giao diện báo số bộ tìm được, số bộ còn thiếu và
  các loại không còn đủ dữ liệu để tạo bộ tiếp theo.
- Bảng tổng hợp ghi rõ INV/BL và cách ghép; bảng chi tiết có `TEST_CASE_NO` và
  `TEST_REQUIRED_TYPE`. **Tải CSV các dòng đã chọn** tải đúng bảng chi tiết đang xem.
- Mỗi lần tìm lấy tối đa 100 bộ. Bấm **Tìm thêm case** để loại toàn bộ `BL_SRC_NO`
  đã dùng trong các lần trước, kể cả BL góp vào một bộ ghép. Số case được đánh tiếp
  và CSV chứa kết quả của lần tìm đang xem. Danh sách BL đã dùng được lưu theo job
  trong phiên tab trình duyệt. **Bắt đầu lượt mới** cho phép chọn lại các BL đó.
- Mỗi bộ có 1–20 loại. Tìm theo dữ liệu cache của job, không gọi lại API nguồn.
- Khi phải ghép nhiều BL, chọn BL bao phủ nhiều loại còn thiếu nhất, theo thứ tự
  dữ liệu nếu bằng nhau. Đây là cách chọn mẫu, không bảo đảm số bộ tối đa về mặt tổ hợp.

API: `POST /api/v1/jobs/{job_id}/test-cases/search`

```json
{
  "sheet": "all_cases",
  "type_field": "SUBPROCESS",
  "required_types": ["FRT", "MRI", "DND"],
  "case_count": 3,
  "excluded_bl_numbers": [],
  "filter_expr": "MIG_FLG != 'X'"
}
```

Kiểm tra: `.\.venv\Scripts\python.exe -m unittest discover -s tests -v`.

## Nhiều Distinct field

Trong Lọc Case → Group condition, bấm **+ Thêm distinct field** để chọn nhiều cột.
Minimum distinct đếm **tổ hợp** giá trị của các cột đã chọn trong mỗi nhóm.
Ví dụ `CURR + SUBPROCESS`: `(USD, FRT)` và `(USD, MRI)` là 2 tổ hợp dù chỉ có 1 CURR.
Các tổ hợp trùng nhau chỉ tính một lần. Dòng thiếu bất kỳ thành phần nào không
đóng góp vào số tổ hợp; nếu nhóm đạt điều kiện, vẫn trả đầy đủ các dòng của nhóm.

API nhận `distinct_fields: ["CURR", "SUBPROCESS"]` trong request JSON, hoặc các query
`distinct_fields=CURR&distinct_fields=SUBPROCESS`. `distinct_field` một cột vẫn được hỗ trợ.
Điều kiện được dùng thống nhất cho Rows, Grouped, tra dòng, Excel và tìm case test.

## Secret migration (optional but recommended)

```powershell
python Code\migrate_secrets.py
```

Then rotate/remove secret values from `config.json`.
You can bootstrap from `config.example.json` for a non-secret baseline.

## Quản lý batch trong tab Theo Dõi

- Danh sách chỉ tự cập nhật mỗi 2 giây khi có batch pending/queued/running/đang dừng; khi hết batch hoạt động, dừng polling. Trang tải danh sách một lần khi mở, khi vào tab Theo Dõi hoặc bấm **Làm mới**; tạo/chạy lại batch sẽ bật polling trở lại. Batch tạo từ trình duyệt khác khi trang đang nghỉ cần bấm **Làm mới** để phát hiện.
- Danh sách luôn gồm toàn bộ batch đang chờ/chạy và tối đa 100 batch đã kết thúc gần nhất. Lọc theo trạng thái hoặc tìm theo mã, office, môi trường.
- Chọn **Xem tiến độ / log** để xem riêng từng batch: vị trí hàng chờ, giai đoạn hiện tại, tasks/units, số dòng nhận, phần đã ghi, thời gian chạy và thời điểm có log cuối.
- Thanh phần trăm đo khối lượng lấy dữ liệu theo customer × khoảng ngày. Khi đạt 100%, batch có thể vẫn đang gộp, phân loại hoặc lưu kết quả; chỉ **Hoàn tất** khi cache kết quả sẵn sàng.
- **Hủy** loại batch pending khỏi thực thi. **Dừng** chuyển batch running sang **Đang dừng**; worker chỉ nhận batch tiếp theo sau khi batch hiện tại dừng an toàn. Async hủy request đang chờ; request legacy, thao tác gộp/ghi đồng bộ cần chờ kết thúc (request legacy có timeout 120 giây).
- **Chạy lại** áp dụng cho batch lỗi/đã hủy, tạo mã batch mới với cùng tham số. Batch cũ và log cũ được giữ lại.
- Log có tìm nội dung, lọc lỗi/cảnh báo, tự cuộn và tạm dừng xem. Tạm dừng xem không dừng batch. Trình duyệt giữ tối đa 5.000 dòng; **Tải toàn bộ log** lấy toàn bộ log đã lưu của batch, theo chính sách lưu trữ 7 ngày.
- API log dùng offset bền vững theo SQLite, mỗi trang tối đa 500 dòng, trả `next_offset` và `has_more` để đọc tiếp.
- Tải lại trang khôi phục batch vừa mở. Backend khởi động lại sẽ nạp lại pending theo FIFO; batch running/đang dừng bị gián đoạn được đánh dấu lỗi kèm lý do để người dùng chủ động chạy lại.
- Backend dùng 1 process/1 worker pipeline. Không chạy nhiều Uvicorn worker cùng dùng một SQLite/hàng chờ trong bộ nhớ.
