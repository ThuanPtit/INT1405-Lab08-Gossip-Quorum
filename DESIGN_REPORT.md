# Báo cáo thiết kế — Lab 08: Distributed Gossip & Quorum Simulator

## 1. Mục tiêu
Mô phỏng cụm 5 replica server (`S1..S5`) lưu trữ Key-Value phân tán, giao tiếp
**qua TCP socket thật**, giải quyết hai bài toán:
1. **Gifford Quorum Voting** (`NW=3, NR=3`) đảm bảo mọi lần đọc thấy bản ghi mới nhất.
2. **Anti-Entropy Push-Pull định kỳ** + **Tombstone** để đồng bộ node trễ và xóa
   dữ liệu mà không làm "hồi sinh" giá trị cũ.

## 2. Kiến trúc (5 tiến trình socket)
```
         Quorum client (QuorumSystem) -- TCP RPC --> S1..S5
   ┌──────────────────────────────────────────────────────────────┐
   │ S1 (TCP:8101)   S2 (TCP:8102)   S3 (TCP:8103)               │
   │ S4 (TCP:8104)   S5 (TCP:8105)                               │
   │ mỗi replica: ReplicaServer = TCP listener + gossip thread    │
   │ store: key -> {val, version_number, is_tombstone}            │
   └──────────────────────────────────────────────────────────────┘
        mỗi 2s: chọn ngẫu nhiên 1 peer -> GOSSIP_SYNC (push-pull)
```
- `replica.py`: `ReplicaNode` (store + logic phiên bản) và `ReplicaServer`
  (TCP server JSON theo dòng + thread gossip nền + đối chiếu digest).
- `replica_server.py`: chạy 1 replica thành tiến trình độc lập.
- `quorum_system.py`: `QuorumSystem` điều phối client thao tác quorum qua socket
  (`WRITE`, `DELETE`, `READ`, `GOSSIP_TRIGGER`, `STAT`) tới 5 replica.
- `run_demo.py`: spawn 5 tiến trình `replica_server.py`, chạy 6 kịch bản.

## 3. Gifford Quorum
Chọn `N=5, NW=3, NR=3`. Hai bất đẳng thức Gifford:
- `NR + NW = 6 > 5 = N` → mọi tập đọc và tập ghi giao nhau ít nhất 1 node, nên
  đọc quorum luôn chứa bản ghi có version cao nhất.
- `2 * NW = 6 > 5 = N` → hai ghi đồng thời không thể dùng hai tập node rời nhau.

`QuorumSystem.__init__` kiểm tra điều kiện này và ném `ValueError` nếu vi phạm
(được kiểm chứng trong `test_quorum_gossip.py`).
Ghi thành công khi nhận đủ `NW` ACK; các node còn lại bị đánh dấu stale. Đọc gửi
RPC tới các node trong quorum, chọn record có `version_number` lớn nhất; nếu đó là
tombstone thì trả "đã xóa".

## 4. Periodic Push-Pull Anti-Entropy
Mỗi `ReplicaServer` có thread nền `_gossip_loop`: ngủ `gossip_interval` giây, chọn
ngẫu nhiên 1 peer trong danh sách, rồi:
1. Gửi `GOSSIP_SYNC {sender, digest}` — digest là bản tóm tắt `key -> [version, tombstone]`.
2. Peer so sánh digest, trả về các entry mà peer mới hơn (để initiator **pull**)
   và danh sách key mà initiator mới hơn (để initiator **push**).
3. Initiator áp dụng entry mới hơn (`version` lớn hơn) và gửi `GOSSIP_PUSH`
   chứa các entry mới hơn sang peer.
Mỗi block truyền đều có log `GOSSIP initiates Push-Pull...` và
`Memory State Updated -> key=... val=... (Ver ...)`.

## 5. Tombstone & chống hồi sinh
Khi xóa key, client ghi tombstone với `version = version_cũ + 1` và
`is_tombstone = true` lên `NW` node. Gossip chỉ áp dụng entry khi
`version` **lớn hơn hẳn** bản hiện có, nên một replica trễ còn giữ dữ liệu
version cũ không thể ghi đè tombstone. Demo kịch bản 5 kiểm chứng việc cố tình
ghi Ver 1 vào S4 (đã có tombstone Ver 2) bị từ chối (`accepted=False`).

## 6. Kiểm thử & kết quả
- `run_demo.py` ghi `trace_output.log`: 5 tiến trình socket, ACK quorum, gossip tự
  động lan truyền từ S3/S1 sang S4/S5, hội tụ tombstone, kiểm tra chống hồi sinh.
- `test_quorum_gossip.py`: 5 test — điều kiện Gifford, write + stale detection,
  quorum read, anti-entropy trigger, tombstone chống hồi sinh (tất cả qua socket).
