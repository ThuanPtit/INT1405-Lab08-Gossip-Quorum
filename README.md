# LAB 08 — Distributed Gossip & Quorum KV Store Simulator

## 1. Thông tin trường, khoa và sinh viên

- **Khoa:** Công nghệ Thông tin 2
- **Trường:** Học viện Công nghệ Bưu chính Viễn thông – Phân hiệu Thành phố Hồ Chí Minh
- **Mã sinh viên:** N23DCCN059
- **Họ và tên:** Lê Bá Thuần
- **Email:** n23dccn059@student.ptithcm.edu.vn

## 2. Thông tin học phần

- **Mã học phần:** INT1405
- **Tên học phần:** Hệ thống Phân tán (Distributed Systems)

## 3. Bài giảng

Lecture 08 – Consistency Protocols, Replica Management & Quorum Systems.

## 4. Chương sách và phần/slide liên quan

- **Sách:** Tanenbaum & van Steen – **Chương 7** (Mục 7.4–7.5: Consistency Protocols & Replica Management).
- **Phần / Slide liên quan:** Module 2 (Slides 09–16: Epidemic/Gossip), Module 3 (Slides 17–24: Primary/Quorum) và Module 5 (Slides 33–40: Lab).

## 5. Chủ đề kiến thức

Gifford Quorum (NR, NW), đồng bộ anti-entropy bằng Gossip Push-Pull định kỳ 2 giây giữa các peer ngẫu nhiên, quản lý phiên bản (version) và Tombstone (death certificate) cho phép xoá phân tán.

## 6. Mô tả bài tập được giao

**Đề bài:** 5 replica servers (S1..S5) combining Gifford Quorums (NR, NW), 2s Push-Pull Anti-Entropy gossip, and Tombstones.

Yêu cầu:

- 5 replica server S1..S5 giao tiếp qua TCP socket.
- Cài đặt Gifford quorum với NR/NW cấu hình được: điều kiện `NR + NW > N` và `NW > N/2`; đọc chọn bản ghi có version cao nhất.
- Anti-entropy: mỗi replica định kỳ (2 giây) chọn ngẫu nhiên 1 peer và trao đổi digest (push-pull) để đồng bộ ghi còn thiếu.
- Xoá bằng Tombstone (`is_tombstone`), không để dữ liệu cũ "sống lại".
- Có báo cáo thiết kế giải thích blocking limits và cơ chế phục hồi.

**Sản phẩm cần nộp:** mã nguồn replica/client, log hội tụ anti-entropy & tombstone, báo cáo thiết kế.

**Rubric:**

- Gifford Quorum Voting Implementation (35%): NR/NW cấu hình được, đọc chọn version cao nhất.
- Anti-Entropy Sync Logic (30%): Gossip Push-Pull định kỳ 2 giây giữa peer ngẫu nhiên.
- Tombstone Handling (25%): death certificate (`is_tombstone`) để xoá phân tán.
- Design Report & Documentation (10%): tài liệu rõ ràng giải thích blocking limits và recovery.

## 7. Mục tiêu bài tập

- 5 replica chạy như 5 tiến trình riêng, mỗi replica có thread gossip nền.
- Chứng minh write quorum `NW=3` chỉ ghi S1–S3 → S4, S5 tạm thời cũ (stale); sau đó **không cần can thiệp tay**, gossip tự đồng bộ cả cụm.
- Chứng minh đọc `NR=3` trên các node trộn fresh/stale vẫn lấy đúng bản ghi version cao nhất.
- Chứng minh Tombstone version 2 chặn ghi cũ version 1 (không resurrection).

## 8. Công nghệ sử dụng

| Thành phần     | Công nghệ                                                                                      |
| -------------- | ---------------------------------------------------------------------------------------------- |
| Ngôn ngữ       | Python 3 (thư viện chuẩn, đã chạy trên Python 3.11, Windows 11)                                |
| Giao tiếp      | TCP socket, thông điệp JSON theo dòng (`replica_server.py`)                                    |
| Đồng bộ        | Thread gossip nền, chu kỳ `--gossip-interval 2.0` giây, chọn peer ngẫu nhiên, push-pull digest |
| Dữ liệu        | `key -> {val, version_number, is_tombstone}`                                                   |
| Thư viện ngoài | **Không có**                                                                                   |

| File                    | Vai trò                                                                                                                         |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `replica.py`            | `ReplicaNode` (store + version/tombstone + logic chọn bản ghi mới nhất) và `ReplicaServer` (TCP server + thread gossip định kỳ) |
| `replica_server.py`     | Tiến trình chạy 1 replica (`--id`, `--port`, `--peers`, `--gossip-interval`)                                                    |
| `quorum_system.py`      | Client gửi `WRITE`/`DELETE`/`READ`/`GOSSIP_TRIGGER`/`STAT` tới các replica                                                      |
| `run_demo.py`           | Spawn 5 replica process + chạy 6 kịch bản demo, lưu `trace_output.log`                                                          |
| `test_quorum_gossip.py` | 5 test tích hợp qua socket thật                                                                                                 |
| `DESIGN_REPORT.md`      | Báo cáo thiết kế (kiến trúc, quorum, gossip, tombstone)                                                                         |
| `trace_output.log`      | Log console của lần chạy demo                                                                                                   |
| `run_demo.bat`          | Chạy nhanh trên Windows                                                                                                         |

## 9. Hướng dẫn cài đặt môi trường

1. Cài Python 3.10+ và mở PowerShell mới:

   ```powershell
   python --version
   ```

2. Không cần cài thư viện ngoài.

## 10. Hướng dẫn thực thi chương trình

Chạy từ thư mục `lab8_gossip_quorum` (PowerShell):

```powershell
cd D:\HocPhan_2026-2027\CacHeThongPhanTan\giuaKy\lab8_gossip_quorum

python run_demo.py             # spawn 5 replica process + 6 kịch bản (~20-30 giây)
python test_quorum_gossip.py   # 5 test tích hợp qua socket
```

Chạy tay 1 replica (mở terminal riêng):

```powershell
python replica_server.py --id 1 --port 8101 --peers 127.0.0.1:8102,127.0.0.1:8103,127.0.0.1:8104,127.0.0.1:8105 --gossip-interval 2
```

**Kết quả mong đợi khi thành công:**

- Demo in lần lượt 6 kịch bản: (1) write quorum `NW=3` lên S1–S3 → S4, S5 stale; (2) `Cluster converged automatically: True` sau gossip 2 giây; (3) quorum read `NR=3` từ node trộn; (4) delete → tombstone version 2, `Cluster converged on tombstone: True`; (5) ghi cũ version 1 bị từ chối (`accepted=False`), S4 vẫn tombstone version 2; (6) `All 5 replicas converged on keys user1,user2: True`; cuối cùng in `DEMO COMPLETE`.
- `python test_quorum_gossip.py` in `Ran 5 tests ... OK`.

**Lỗi thường gặp:**

| Triệu chứng                                    | Cách xử lý                                                                          |
| ---------------------------------------------- | ----------------------------------------------------------------------------------- |
| `OSError: [WinError 10048]` port 8101–8105 bận | Đóng tiến trình cũ (`replica_server.py`) hoặc chờ vài giây chạy lại                 |
| Demo chờ lâu hơn dự kiến                       | Bình thường: gossip chạy mỗi 2 giây, hội tụ cần 1–3 chu kỳ (tối đa 15 giây timeout) |
| Console lỗi font tiếng Việt                    | `chcp 65001`                                                                        |

## 11. Kết quả thực thi và ảnh chụp màn hình

Chương trình đã chạy thật trên máy (Python 3.11, Windows 11), ảnh chụp nằm trong `screenshots/`:

| Ảnh | Chạy lệnh gì | Kết quả thấy trong ảnh | File sinh ra |
| --- | --- | --- | --- |
| `screenshots/demoLab8.png` | `python run_demo.py` (terminal trong VS Code) | **SCENARIO 5: NO RESURRECTION** — `[DEMO] Inject stale write Ver 1 to S4 -> accepted=False | S4 still version=2 tombstone=True`; **SCENARIO 6: FINAL CLUSTER MEMORY STATE & GOSSIP CONVERGENCE CHECK** — các dòng `[S2]..[S5] GOSSIP Push-Pull ...`, `[S5] Memory State Updated -> key='user2' val='Alice' (Ver 1) from S4`; cuối cùng **`[DEMO] All 5 replicas converged on keys user1,user2: True`** và **`DEMO COMPLETE: socket replicas, Gifford quorum, periodic push-pull gossip, tombstone delete and anti-resurrection all verified.`** | `trace_output.log` (log console của lần chạy — lưu bằng `python run_demo.py | Tee-Object trace_output.log`) |

- 5 replica chạy như 5 tiến trình riêng (port 8101–8105), gossip 2 giây/lần; không sinh file dữ liệu khác ngoài `trace_output.log`.

## 12. Dữ liệu mẫu, file sinh ra và kết quả kiểm tra

Đã chạy lại khi hoàn thiện: `python test_quorum_gossip.py` → **Ran 5 tests — OK**. `python run_demo.py` đã chạy trước đó → `All 5 replicas converged on keys user1,user2: True` (log `trace_output.log`, ảnh `screenshots/demoLab8.png`).

| File | Dữ liệu mẫu | Sinh ra khi chạy | Có trên GitHub |
| --- | --- | --- | --- |
| `run_demo.py` | Ghi mẫu các key `user1`, `user2` qua quorum N=5, W=3 (ghi), R=3 (đọc); `user1` bị xoá bằng tombstone (v2), `user2="Alice"` (v1); sau đó cố tình ghi đè bản cũ `user1` (v1) vào S4 để thử chống "resurrection" | 5 replica chạy như 5 tiến trình riêng (port 8101–8105, gossip 2s/lần); in console, lưu `trace_output.log` | Có |
| `test_quorum_gossip.py` | 5 test cho `quorum_system.py` + `replica.py` (nhưng dùng dữ liệu mẫu nội bộ của test) | In console | Có |
| `quorum_system.py`, `replica.py`, `replica_server.py` | — | — | Có |
| `trace_output.log`, `DESIGN_REPORT.md` | — | `trace_output.log`: log lần chạy demo thật (lưu bằng `Tee-Object`) | Có |
