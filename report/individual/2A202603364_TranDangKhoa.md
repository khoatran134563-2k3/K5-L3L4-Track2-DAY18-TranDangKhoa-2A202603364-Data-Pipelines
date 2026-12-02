# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Trần Đăng Khoa
- MSSV: 2A202603364
- Level: L3L4
- Track: Track2
- Day: DAY18
- Lớp: [Học viên bổ sung lớp cụ thể]
- Repo bài nộp: https://github.com/khoatran134563-2k3/K5-L3L4-Track2-DAY18-TranDangKhoa-2A202603364-Data-Pipelines
- Phiên bản bằng chứng: Đối chiếu bằng SHA-256 của source ở mục 3. Baseline là `a48b062`.
- Môi trường xác minh: Windows, PowerShell, Python 3.12.14 trong `.venv`, pytest 8.4.2.

## 2. Tóm tắt cách làm

Lab dùng các bài diễn tập độc lập. M1 so sánh snapshot nguồn với lịch sử CDC. M2 ghi dữ liệu nghiệp vụ và outbox trong cùng transaction rồi định tuyến sự kiện. M3 nạp fixture CDC trực tiếp vào broker mô phỏng để so sánh sink merge và append, mỗi kiểu chạy một lượt bình thường và một lượt có crash. M4 đo WAL khi connector dừng và phục hồi. M5 kiểm tra tương thích schema theo quy tắc BACKWARD của lab.

## 3. Kết quả và bằng chứng

Code nằm trong [template.py](../../lab/src/template.py). SHA-256 của file tại lúc chạy bộ test cuối là `6ba8f2bf4258c02aa358d1c0b25f455c6b4715e8f720892541f880995d790d3d`.

**CP0.** `pip check` thành công. `check_frozen.py` xác nhận 17/17 file và smoke kết thúc với exit 0. Runner cho 10 test core, 18 test edge/FROZEN và 5 test content scope đều đạt, mỗi lệnh exit 0. [Log core](../../lab/results/pytest-core.txt) · [Log edge và FROZEN](../../lab/results/pytest-edge.txt)

### M1 — Delete Visibility

Tạo slot trước khi nạp seed, cập nhật vận đơn hop rồi xóa cứng `LX-DEL-001`. Snapshot cuối không còn vận đơn đã xóa và hop đã qua trạng thái `DELIVERY_FAILED`. CDC ghi đủ `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`, cùng 1 delete envelope và 1 tombstone. Envelope delete có `before` và `after=None`. Tombstone giữ key với `value=None`. Hai test M1 đạt. [Log core](../../lab/results/pytest-core.txt)

### M2 — Transactional Outbox

`SourceDatabase.transaction()` bao hai lần ghi. Khi ném `RuntimeError` giữa chúng, transaction rollback và cả hai bảng của DB thử nghiệm rỗng. Khi commit thành công, mỗi bảng có một dòng. Router dùng topic `logix.outbox.event.Shipment`, lấy key từ `aggregateid` và gắn hai header `event_id`, `event_type`. Cùng key vào chung partition và giữ thứ tự produce trong partition. Ba test M2 đạt. [Log core](../../lab/results/pytest-core.txt)

### M3 — Crash-and-Replay Proof

Mỗi lượt có broker và sink riêng. Trong lượt crash, consumer ghi sink trước khi commit offset. Crash sau message thứ tư để nguyên offset đã commit. Lượt replay giữ nguyên broker, group và sink, vì vậy các message đã ghi trước crash có thể được giao lại. Tombstone vẫn được đếm và theo dõi offset. Sau khi hoàn tất batch, consumer commit offset lớn nhất đã thấy cộng một theo từng partition.

| Lượt đối chứng, ngưỡng 4 | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- Chênh lệch append baseline so với golden là **+7 dòng và +5.200.000 VND**. Append lưu các lần cập nhật, bản retry sẵn trong fixture và dòng lịch sử của vận đơn đã xóa.
- Phần tăng thêm do crash/replay so với append baseline là **+4 dòng và +3.050.000 VND** ở ngưỡng 4.
- Cả ba ngưỡng đều cho `merge_matches_golden=True` và `append_corrupted=True`. Golden, merge replay và append baseline giữ nguyên bộ ba chỉ số tương ứng ở cả ba ngưỡng.

| Ngưỡng | Dòng append có replay | Tổng COD (VND) | SHA-256 append có replay | Dòng tăng do replay |
|---:|---:|---:|---|---:|
| 2 | 14 | 9.200.000 | `499d4ed17603c27bf359499a968c4466c8e0138dd80ff08d5bddd3ce3d002215` | 2 |
| 4 | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` | 4 |
| 8 | 19 | 12.700.000 | `6dabd541bf3de1394b41ef3dc154c2301e4cbbcf453e5eb0d5ed620484b7c219` | 7 |

Ở ngưỡng 8, một message trong phần đã xử lý trước crash là delete, nên append tăng 7 dòng. Merge dùng khóa vận đơn và LSN để giữ trạng thái mới. Delete watermark chặn sự kiện cũ hoặc ngang LSN làm sống lại dòng đã xóa. Hàm băm dùng snapshot sắp thứ tự và JSON canonical. Kết quả xác nhận merge hội tụ trong mô phỏng, với cơ chế giao nhận at-least-once. [Log core](../../lab/results/pytest-core.txt) · [Log edge](../../lab/results/pytest-edge.txt)

### M4 — Replication Slot Hygiene

Với 12 lượt ghi noise, lag khi pause là **50.918 byte** và vượt ngưỡng 32.768 byte. Resume rồi emit heartbeat đưa lag về **0 byte** bằng cách tiến vị trí xác nhận. Drop slot rồi reclaim đưa lượng WAL giữ lại về **0 byte**. Hai phép đo dùng `get_slot_lag_bytes()` và `total_retained_wal_bytes()` tương ứng. Test M4 đạt. [Log core](../../lab/results/pytest-core.txt)

### M5 — Schema Evolution BACKWARD

v1 và v2 được chấp nhận, trong đó v2 thêm `cod_fee_vnd` với mặc định 0. v3 bị từ chối vì thêm trường bắt buộc `customs_clearance_code` thiếu default. v4 bị từ chối vì đổi kiểu `cod_amount_vnd` từ `int` sang `string`. Registry còn hai phiên bản đã chấp nhận. Hai test M5 đạt. [Log core](../../lab/results/pytest-core.txt)

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua phần thực hành Docker/dbt. Tất cả kết quả trên chạy cục bộ.

## 4. Quyết định kỹ thuật

Consumer giữ offset lớn nhất theo partition vì thứ tự duyệt theo LSN có thể khác thứ tự offset. Commit một lần sau khi xử lý batch làm rõ cửa sổ giữa ghi sink và xác nhận offset. Khi crash, chấp nhận replay phần đã ghi để thử cơ chế bảo vệ trạng thái của merge. SQLite trong RAM cung cấp mô hình transaction và sink. WAL, broker, connector và registry là mô phỏng cục bộ, với quy tắc schema giản lược và watermark trong bộ nhớ.

## 5. Khó khăn và cách xử lý

Python 3.13 qua đường dẫn đăng ký bị từ chối trong phiên PowerShell. Codex tạo venv bằng Python 3.12.14 đã có sẵn. Pip ban đầu gặp `WinError 10013` và cài được pytest sau khi chạy với quyền mạng. Starter thất bại ở các test hành vi vì các hàm còn giá trị placeholder. Sau khi triển khai, cả năm lượt kiểm theo milestone và bộ regression cuối đều đạt.

## 6. Tự đánh giá và sử dụng AI

Codex triển khai bảy hàm, chạy test, trích xuất số đo và soạn báo cáo kỹ thuật theo quyền dùng AI mà học viên đã thông báo. Các phép đo ở trên do Codex chạy trên workspace cục bộ. CP1–CP5 đã đạt kiểm tra kỹ thuật tại máy. Điểm chính thức phụ thuộc rubric và vấn đáp. Việc học viên tự chạy lại và đối chiếu kết quả chưa được xác nhận.

## 7. Tài liệu tham khảo

- [Hướng dẫn thực hành Lab 18](../../docs/student_guide.md)
- [Rubric Lab 18](../../docs/RUBRIC.md)
- [Phạm vi mô phỏng của engine](../../docs/references/README.md)
