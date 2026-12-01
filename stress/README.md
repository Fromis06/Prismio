# Prismio Stress Lab

Bộ benchmark riêng, chạy **engine Prismio thật** không cần TUI. Không thay đổi mã engine.

Kết quả kiểm chứng thực tế 100k / 1M / 10M và đối chứng adaptive: [BENCHMARK.md](BENCHMARK.md).

## Chạy

Yêu cầu Docker Desktop đang chạy (Linux containers). Từ thư mục gốc:

```powershell
.\stress\start.ps1
```

Hoặc trên mọi hệ điều hành:

```sh
docker compose -f stress/compose.yml up -d --build
```

Mở http://localhost:8090, sửa cấu hình rồi bấm **Run benchmark**. Mặc định: 100k, 1M, 10M event × 3 lượt mỗi mức. Các lượt chạy tuần tự; mỗi lượt có nhiều writer đồng thời. Nút **Dừng & dọn dữ liệu** hủy lượt đang chạy và dọn database. Giao diện cập nhật sau 2 giây. Lịch sử báo cáo xem lại được sau restart.

`config.json` là mặc định lúc dashboard khởi động; restart dashboard sau khi sửa file. Sửa trên giao diện áp dụng cho suite mới, được lưu cùng báo cáo. Không cần Go/Python/Node trên host.

## Chạy local, không Docker

Để tránh chi phí RAM/VM của Docker Desktop, dùng **hai database PostgreSQL dành riêng cho benchmark** trên PostgreSQL local. Có thể đặt hai database trên một server, nhưng đây là topology khác với hai container: ghi lại topology khi so sánh. Cần Go 1.26.1, PostgreSQL nguồn bật `wal_level=logical`, có replication slot và WAL sender khả dụng. Role cần quyền replication, tạo/drop bảng và publication; bước cleanup CHECKPOINT cần superuser hoặc quyền `pg_checkpoint`. Không sử dụng database đang phục vụ ứng dụng.

PowerShell, tại thư mục gốc (thay URL bằng hai database test đã tạo):

```powershell
.\stress\start-local.ps1 `
  -SourceUrl 'postgres://user:password@localhost:5432/stress_source?sslmode=disable' `
  -TargetUrl 'postgres://user:password@localhost:5432/stress_target?sslmode=disable'
```

Mở http://localhost:8091. Script chỉ build và chạy harness, không tự cài/start PostgreSQL hoặc tạo database. Không cần mở Docker. Cùng giao diện, config, kiểm tra toàn vẹn, cleanup và định dạng báo cáo. Ctrl+C dừng suite và đợi cleanup. Nếu kill cứng, lần Run tiếp theo dọn trước khi chạy.

Linux/macOS:

```sh
go build -o stress/bin/stress ./stress
SOURCE_URL='postgres://user:password@localhost:5432/stress_source?sslmode=disable' \
TARGET_URL='postgres://user:password@localhost:5432/stress_target?sslmode=disable' \
stress/bin/stress -listen 127.0.0.1:8091 -config stress/config.json -reports stress/reports
```

Để so Docker/local, dùng cùng mode manual/automatic, số event, payload, batch, writers, chu kỳ lấy mẫu và số lần lặp. Ghi lại phiên bản/cấu hình PostgreSQL và nơi lưu dữ liệu. Không trộn các kết quả thành một mean chung. Docker có thể tranh chấp RAM/ổ đĩa với host dù container không bị quota CPU; số đo Docker không phải trần hiệu năng của engine.

## Cấu hình

| Trường | Ý nghĩa | Khoảng |
|---|---|---|
| events | Số INSERT mỗi lượt | 1–100,000,000; tối đa 20 mức |
| repetitions | Lặp mỗi mức | 1–100 |
| writers | Writer đồng thời | 1–64 |
| transaction_size | Event mỗi transaction nguồn | 1–100,000 |
| payload_bytes | Payload text mỗi event | 1–65,536 byte |
| sample_ms | Chu kỳ COUNT tại đích | 100–60,000 ms |
| timeout_seconds | Deadline setup + tải + xác minh | 10–86,400 s |
| cooldown_seconds | Nghỉ sau mỗi lượt | 0–3,600 s |
| workers | Worker CDC | 1–128 |
| batch_size | Batch ghi đích | 1–200,000 |
| batch_timeout_ms | Timeout gom batch | 1–60,000 ms |
| tuning | Chế độ engine | manual / automatic |

Tham số Prismio khác giữ mặc định `NewDefaultConfig`. Automatic chạy tuner gốc. Mỗi lượt dùng process mới để cô lập bộ đếm, pool và goroutine.

## Phương pháp đo

- Ghi `INSERT … SELECT generate_series` theo transaction giới hạn → logical replication → Prismio → bảng đích.
- **EPS end-to-end** = N / thời gian từ lúc bắt đầu phát tải đến lần COUNT quan sát đủ N bản ghi đích. Bao gồm phát tải, chờ pipeline và lấy mẫu; không gồm setup, xác minh và cleanup.
- **EPS theo thời gian** = chênh lệch COUNT đích / thời gian thực giữa hai mẫu. Số capture chỉ dùng quan sát, không quyết định PASS.
- Xác minh ngoài khoảng đo: COUNT, toàn bộ ID trong [1,N], payload chính xác trên cả nguồn và đích. PRIMARY KEY bảo đảm duy nhất. Thiếu/sai dữ liệu, lỗi hoặc timeout là FAIL và bị loại khỏi thống kê EPS.
- Mean, median, min, max và population standard deviation trên các lượt PASS. Một lượt không chứng minh độ ổn định.
- Heap là Go heap của process chứa engine và generator, không phải tổng RAM/RSS Docker hoặc PostgreSQL.

Đây là **INSERT-only**, ID tuần tự, payload `repeat('x', payload_bytes)`. Payload dễ nén, nhất là khi TOAST kích hoạt; không đại diện JSON ngẫu nhiên/production. Không đo latency mỗi event, không suy ra p95/p99 latency từ EPS. COUNT(*) quét dữ liệu, có chi phí ở 10M; chu kỳ lấy mẫu ảnh hưởng EPS, đặc biệt lượt ngắn. Giữ nguyên cấu hình đo khi so sánh. Không có warmup; cache OS/DB không bị xóa giữa lượt. Generator và engine dùng chung container; CPU, ổ đĩa và giới hạn Docker Desktop ảnh hưởng kết quả.

## Báo cáo

Mỗi suite tạo `stress/reports/<UTC timestamp>/`:

- `report.html`: offline, biểu đồ từng lượt và mean EPS theo mức tải, không cần CDN.
- `report.md`: bảng benchmark và phương pháp đo.
- `report.json`: kết quả, mẫu đo, cấu hình, môi trường runtime.
- `runs.csv`: một dòng mỗi lượt.
- `config.json`, `<events>-<repetition>.log`: tái hiện cấu hình/lỗi engine.

Báo cáo cập nhật sau mỗi lượt và cuối suite. Kill cứng có thể chỉ còn các lượt trước; không tự resume. Git revision mặc định `unknown`; gắn bằng `docker compose -f stress/compose.yml build --build-arg REVISION=<commit>` rồi `up -d`. Khi chia sẻ benchmark, ghi thêm CPU/RAM/ổ đĩa và giới hạn Docker Desktop.

## Dọn dữ liệu

Supervisor đợi worker thoát rồi **drop bảng nguồn/đích, publication, replication slot và checkpoint riêng của stress test** sau mọi lượt, kể cả lỗi, timeout và Stop. Cleanup có deadline riêng, không bị hủy theo lượt. Cleanup lỗi thì dừng suite, hiện lỗi và không chạy tiếp. DROP giải phóng bảng/index; bỏ slot ngừng giữ WAL; CHECKPOINT cho phép tái sử dụng WAL. PostgreSQL vẫn giữ WAL nền để tái sử dụng, volume không về 0 byte.

Chỉ báo cáo/log được giữ lâu dài. Nếu Docker bị kill/mất điện, Run tiếp theo dọn dữ liệu sót trước khi tạo lượt mới. Xóa toàn bộ container và **volume riêng của stress**, kể cả WAL nền:

```sh
docker compose -f stress/compose.yml down -v
```

Báo cáo bind mount vẫn còn. Database không publish cổng host; dashboard chỉ bind 127.0.0.1. Không trỏ `SOURCE_URL`/`TARGET_URL` sang production: bộ test quản lý object cố định `prismio_stress_*`. Chỉ một supervisor cho một cặp database.

## Kiểm tra

Docker build chạy unit tests stress/internal và `go vet ./stress`. Hoặc với Go 1.26.1:

```sh
go test ./stress ./internal/...
go vet ./stress
```

Smoke qua UI: events `1000`, repetitions `2`, sample_ms `200`; kiểm tra 2 PASS, mở HTML, xác nhận bảng/slot biến mất. Sau đó chạy preset đầy đủ để benchmark.

Hoặc chạy `.\stress\test-smoke.ps1` khi không có suite đang chạy. Script kiểm tra lặp, file báo cáo, hủy, timeout và xác nhận trực tiếp bảng/slot/publication đã bị xóa. Test timeout cố tình tạo FAIL trong lịch sử.

API: `GET /api/status`, `POST /api/run` với JSON config và header `X-Prismio-Stress: 1`, `POST /api/stop` cùng header. Các lỗi validation trả 400; suite trùng trả 409. API điều khiển yêu cầu header để chặn form cross-site; dashboard dành cho localhost, không phải dịch vụ public.
