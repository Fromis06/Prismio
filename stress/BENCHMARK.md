# Benchmark thực tế — 2026-09-29

Đo trong Docker Desktop trên máy phát triển: Docker thấy 12 CPU logic và 7,36 GiB RAM, không đặt quota CPU/RAM riêng cho các container. Hai PostgreSQL 16 dùng named volumes; generator và engine chung container. Go 1.26.1, Linux amd64.

## Kết quả kiểm chứng ban đầu

| Events | Tuning | Lượt | Thời gian end-to-end | EPS | Toàn vẹn |
|---:|---|---:|---:|---:|---|
| 100.000 | manual | 1 | 6,028 s | 16.589 | PASS |
| 1.000.000 | manual | 1 | 52,106 s | 19.192 | PASS |
| 10.000.000 | manual | 1 | 528,984 s | 18.904 | PASS |
| 1.000.000 | automatic | 1 | 46,134 s | 21.676 | PASS |

Đối chứng phụ manual 1M, chu kỳ COUNT 10 giây: 50,215 giây, 19.914 EPS, PASS (`reports/20260929T025224.474051905Z/`). Chưa thấy khác biệt lớn so với COUNT 2 giây ở 1M. Đây không phải phép tách chi phí COUNT chính xác: thời điểm phát hiện hoàn tất bị làm tròn theo chu kỳ đo, cache và thứ tự chạy khác nhau; chưa thử đối chứng này ở 10M.

Cấu hình: 4 writers, 1.000 event/transaction, payload text 512 byte lặp, 10 CDC workers ban đầu, batch ban đầu 5.000, batch timeout ban đầu 200 ms, COUNT đích mỗi 2 giây. Mỗi lượt có process, bảng, slot và checkpoint mới. Không warmup, không xóa cache hệ điều hành/database. Git revision image chưa gắn (`unknown`).

EPS được đo từ lúc phát tải đến lần COUNT thấy đủ dữ liệu đích, sau đó xác minh toàn bộ ID/payload. Bản ghi sai/thiếu sẽ FAIL. Riêng 10M: phát tải nguồn khoảng 119,27 giây, toàn bộ end-to-end khoảng 528,98 giây.

Adaptive cao hơn khoảng 12,94% trong lần đối chứng 1M này. Log xác nhận batch size và workers thay đổi. **Một lượt mỗi cấu hình không chứng minh mức cải thiện ổn định hoặc quan hệ nhân quả**; cache, tải máy và thứ tự chạy chưa được kiểm soát. Nên lặp nhiều lượt, đổi thứ tự manual/automatic trước khi kết luận.

Không trực tiếp so với ~40k EPS tham khảo trong README gốc: workload, hệ thống lưu trữ, cấu hình và ranh giới đo chưa được chuẩn hóa. Mã engine hiện giữ một luồng ghi batch tuần tự trên mỗi đích; tăng processing workers không đồng nghĩa tăng số kết nối ghi song song. COUNT(*) định kỳ cũng tạo tải đọc, nhất là với 10M.

## Dữ liệu và báo cáo

Sau suite 100k/1M/10M, đã kiểm tra trực tiếp: không còn bảng test ở hai database, không còn replication slot/publication của stress. Database nguồn còn khoảng 7.599 kB, đích 7.543 kB. WAL nguồn còn 1.024 MB để PostgreSQL tái sử dụng, không phải dữ liệu event còn trong bảng. `docker compose -f stress/compose.yml down -v` xóa cả volume riêng nếu muốn giải phóng phần nền này.

Báo cáo gốc nằm trên máy đã chạy, trong các thư mục được Git ignore:

- `reports/20260929T023920.979088549Z/`: suite manual 100k / 1M / 10M.
- `reports/20260929T025107.358972122Z/`: đối chứng automatic 1M.

Mỗi thư mục chứa HTML offline, JSON samples, CSV, Markdown, cấu hình và log. Các số ở đây là kết quả đo trên môi trường nêu trên, không phải cam kết hiệu năng cho môi trường khác.

## Kiểm tra vòng đời

`test-smoke.ps1` đã PASS trên Docker: hai lượt liên tiếp, kiểm tra toàn vẹn, tải đủ bốn định dạng báo cáo, hủy một lượt đang chạy, timeout một lượt; sau mỗi trường hợp xác nhận không còn bảng nguồn/đích, replication slot hay publication test. Các FAIL do test timeout là có chủ đích. Unit tests stress/internal và `go vet ./stress` cũng đã PASS trong Docker build.

Người dùng ghi nhận khoảng 40k EPS khi chạy local ngoài Docker. Chưa chạy cùng harness trên PostgreSQL local để xác nhận hoặc so sánh trực tiếp; dùng `start-local.ps1` với database benchmark riêng để thực hiện đối chứng cùng cấu hình.
