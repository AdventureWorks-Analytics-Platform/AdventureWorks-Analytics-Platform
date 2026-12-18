# Task Breakdown: Airflow và dbt

**Trạng thái:** Draft để review và tạo implementation tickets  
**Phạm vi:** Sales Performance pipeline  
**Tài liệu kiến trúc/spec:** [AIRFLOW_DBT_IMPLEMENTATION_SPEC_VI.md](./AIRFLOW_DBT_IMPLEMENTATION_SPEC_VI.md)

## Review decisions

- **Snapshot Bronze:** đã chốt chiến lược current-only. dbt xử lý Bronze hiện hành sau khi Bronze gate thành công; phase này không hỗ trợ tái chạy Silver từ Bronze snapshot lịch sử sau khi Bronze được thay mới. Manifest, strict-zero gate và PostgreSQL lease store/CLI integration đã được implement một phần trong T03. Recovery chỉ hỗ trợ retry task trong cùng DAG run khi lease còn hợp lệ; DAG run mới phải chạy lại Bronze với snapshot ID mới. Recovery wiring và Airflow DAG-level lease lifecycle còn lại.
- **Publish Silver/Gold:** đã chốt dùng custom dbt materialization để build candidate có version; chỉ promote sau khi toàn bộ tests/validation đạt và cập nhật current pointer nguyên tử. Không ghi trực tiếp đè lên schema đang phục vụ Power BI.
- **Python Gold:** đã chốt giữ Python Gold làm baseline trong migration; sau khi dbt đạt parity và cutover, deprecate Python `--stage gold`. Không duy trì hai đường Gold làm fallback lâu dài.
- **Load mode:** đã chốt full refresh trong phase này. Incremental extraction/change tracking được hoãn thành scope tương lai; không bật `--mode incremental` khi nó chưa có semantics incremental thật.
- **Rejected rows:** đã chốt strict-zero. Bất kỳ rejected row nào cũng chặn publish và task downstream; row vẫn được quarantine để điều tra.

## 1. Cách đọc checklist

- Hoàn thành task theo thứ tự dependency ở Mục 2. Tasks không phụ thuộc trực tiếp có thể làm song song.
- `P0` = blocker/nền tảng; cần xong trước khi task phụ thuộc bắt đầu.
- `P1` = bắt buộc cho cutover hoặc vận hành đáng tin cậy trong phase này.
- `P2` = nên làm trong phase này nếu còn trong scope/thời gian; không chặn thử nghiệm ban đầu.
- Các mục `[ ]` là checklist implement/test; đánh dấu hoàn tất sau khi có bằng chứng tương ứng.

## 2. Thứ tự và dependency

```text
T00 Chốt quyết định và contract
 ├─ T01 Sửa phân loại test ───────────────────────────┐
 ├─ T02 Sửa failure attribution ──────────────────────┤
 └─ T03 Chốt snapshot + publication contract         │
      └─ T04 Khởi tạo dbt project                    │
           └─ T05 Migrate và kiểm thử Silver          │
                └─ T06 Migrate Gold, publish,         │
                   giải quyết Python Gold độc lập     │
                    └─ T07 Tạo Airflow DAG ◄──────────┘
                         └─ T08 Reliability, CI,
                            integration và cutover
```

T01 và T02 có thể chạy song song với T03 sau khi T00 xác nhận phạm vi. T04–T08 cần tuân theo dependency đã nêu; không bắt đầu chuyển đổi/cutover Gold trước khi snapshot và publication contract được chốt.

## 3. Checklist theo task

### T00 — Chốt scope, quyết định và contract

**Ưu tiên:** P0  
**Dependency:** Không có  
**Mục tiêu:** Loại bỏ các quyết định kiến trúc còn mở có thể làm phải viết lại models/DAG.

**Implement/design**

- [x] **P0** Xác nhận phạm vi phase là Sales Performance; chưa mở rộng sang Customer, Production/Inventory hoặc Purchasing.
- [x] **P0** Xác nhận phân chia trách nhiệm: Python nạp Bronze; dbt tạo Silver/Gold; Airflow điều phối.
- [x] **P0** Chốt chiến lược Bronze current-only: dbt xử lý Bronze hiện hành sau gate; không cam kết backfill Bronze lịch sử trong phase này.
- [x] **P0** Chốt snapshot ID lifecycle: mỗi lần thử full Bronze có ID mới; dbt retries dùng lại ID của Bronze attempt đã thành công; chạy lại toàn DAG tạo snapshot mới.
- [x] **P0** Chốt Python Bronze pipeline là nguồn tạo snapshot ID; tạo/persist parent manifest trước khi load targets và trả ID trong report cho Airflow.
- [ ] **P0** Gắn snapshot ID đã persist với kết quả Bronze hiện hành, Silver version và Gold version.
- [x] **P0** Chốt hướng lưu manifest bền vững: manifest riêng gồm bản ghi snapshot và trạng thái theo từng Bronze target; liên kết với ingestion run/load audit hiện có.
- [x] **P0** Chốt Bronze_READY gate: đủ cả 7 targets, mọi target publish thành công và `rows_rejected = 0`; thiếu/failed/rejected thì dbt không chạy.
- [x] **P0** Chốt manifest lifecycle: parent `RUNNING` → `BRONZE_READY` hoặc `FAILED`; chuẩn bị đủ target entries trước khi load; partial snapshot không được dùng.
- [x] **P0** Chốt Bronze publish theo từng bảng trong phase; không thêm atomic Bronze candidate. Nếu load dở, manifest FAILED, dbt bị chặn và phải full rerun cả 7 targets; không cam kết rollback Bronze về bộ trước.
- [x] **P0** Chốt `snapshot_id` chỉ nằm trong pipeline manifest/audit metadata, không thêm cột vào từng dòng Bronze; manifest liên kết snapshot với target run/load IDs.
- [ ] **P0** Chốt field/status cụ thể để task/worker khác xác nhận snapshot hiện hành và truy xuất Silver version.
- [x] **P0** Chốt cách tạo candidate và atomic publish cho Silver/Gold: custom dbt materialization + promote riêng sau validation; candidate fail thì current version không đổi.
- [x] **P0** Chốt dùng lại Silver/Gold current-pointer tables hiện có; dbt Gold candidate dùng namespace riêng trong giai đoạn migration và chỉ promote sau parity/cutover.
- [x] **P0** Chốt promoter là Python service/CLI riêng do Airflow gọi; dbt chỉ tạo/test candidate, Python publisher hiện có được tái sử dụng/điều chỉnh cho atomic pointer update và audit.
- [x] **P0** Chốt promoter fail-closed: service tự đọc manifest/candidate, kiểm tra lineage/completeness/validation và zero rejection trước atomic pointer/audit update; không chỉ tin XCom/exit code.
- [x] **P0** Chốt dbt Silver candidate cũng dùng namespace riêng trong migration để chạy đối chiếu không đè candidate Python Silver có cùng snapshot.
- [x] **P0** Chốt dbt candidate identity/schema gắn với `source_snapshot_id`; giữ `gold_version` công khai theo format tuần tự `vNNN` để tương thích.
- [x] **P0** Chốt naming dbt candidate schema: `<layer>_dbt_v<snapshot-id không dấu gạch>` cho Silver/Gold; Gold published `gold_version` vẫn tuần tự `vNNN`.
- [x] **P1** Chốt hành vi với `SUCCESS_WITH_REJECTIONS`: strict-zero, mọi rejected row chặn downstream/publish; Airflow kiểm tra result report/count chứ không chỉ exit code.
- [x] **P1** Chốt mode của phase: full refresh; incremental thật được ghi nhận là future scope.
- [x] **P1** Chốt rejected-row policy: strict-zero; mọi rejected row chặn publish/downstream và phải được điều tra.
- [x] **P1** Chốt policy Python Gold: dùng full Python pipeline làm baseline trong migration; sau parity/cutover deprecate standalone `--stage gold` và cập nhật CLI/README.
- [x] **P1** Chốt cutover gate: parity Python/dbt trên cùng snapshot, dbt tests pass, Power BI smoke test và owner sign-off; chỉ sau đó mới promote dbt Gold và deprecate Python Gold.
- [x] **P1** Chốt retry policy: chỉ retry lỗi hạ tầng tạm thời tối đa 2 lần với delay tăng dần; lỗi dữ liệu/model và lock conflict fail ngay.
- [x] **P1** Chốt timeout policy: đo baseline riêng từng task rồi cấu hình timeout có safety margin; không đặt một giá trị cố định trước khi có số đo.
- [x] **P1** Chốt DAG trong phase này chỉ chạy khi được trigger thủ công; chưa bật schedule.
- [ ] **P2** Trước khi bật schedule, chốt tần suất/giờ chạy và timezone theo thời điểm dữ liệu nguồn sẵn sàng.
- [x] **P0** Chốt single global writer: tối đa một DAG run và Airflow/CLI dùng chung lock; cách triển khai lock thuộc T03.
- [x] **P0** Chốt lock mechanism: durable PostgreSQL lease xuyên suốt DAG; CLI dùng chung, xung đột fail-fast, lease có expiry/renewal để phục hồi khi process chết.
- [x] **P0** Chốt/implement lease owner/schema, TTL 15 phút, heartbeat 60 giây, renewal, release và stale-lock takeover; writers kiểm tra lease trước khi tiếp tục publish.

**Test/review**

- [ ] **P0** Review source-to-target mapping, grain, key, dependencies và tên bảng Power BI đang dùng.
- [ ] **P0** Review một ví dụ cụ thể: cùng `snapshot_id` phải cho Silver và Gold đọc đúng cùng input, kể cả khi task chạy lại.

**Điều kiện hoàn tất**

- [ ] Các quyết định P0 được ghi trong spec hoặc được người sở hữu dự án xác nhận.
- [ ] Không còn dựa vào giả định rằng snapshot ID một mình chứa đủ dữ liệu/metadata để chạy Gold.

---

### T01 — Sửa phân loại test và CI lanes

**Ưu tiên:** P0  
**Dependency:** T00 có thể chạy song song với T02/T03  
**Mục tiêu:** Unit tests chạy được khi không có database; test cần PostgreSQL được chạy ở lane có PostgreSQL.

**Implement**

- [x] **P0** Kiểm tra và phân loại `test_bronze_staging_schema.py` và `test_transactional_checkpoint.py`; cả hai cần PostgreSQL thật.
- [x] **P0** Giữ kết nối DB thật và gắn cả `integration` + `postgres_integration` để:
  - chúng bị loại khỏi `pytest -m "not integration"`;
  - chúng được chọn trong PostgreSQL integration job.
- [x] **P1** Không đổi sang mocks/fakes vì các bài test này đang xác nhận hành vi PostgreSQL thật.
- [x] **P1** Dùng marker đã được khai báo; không cần đổi test configuration, README hoặc CI selectors.

**Test**

- [x] **P0** Unit lane: `.venv64\Scripts\python.exe -m pytest -m "not integration" -q` — 213 passed, 36 deselected.
- [x] **P0** PostgreSQL integration selector cho hai file — 3 passed; các test DB được chọn ở lane có database.
- [x] **P1** CI selectors sẵn có tương thích: unit loại `integration`; PostgreSQL lane chọn `postgres_integration`.

**Điều kiện hoàn tất**

- [x] Unit suite không chọn PostgreSQL integration tests.
- [x] PostgreSQL-dependent tests chạy trong lane có PostgreSQL.
- [x] CI selectors và marker convention nhất quán.

---

### T02 — Sửa failure attribution

**Ưu tiên:** P1  
**Dependency:** Có thể chạy song song với T01/T03  
**Mục tiêu:** Result và logs nói đúng stage gây lỗi.

**Implement**

- [x] **P1** Dùng stage/gate result thực tế để xác định `failed_stage`; Bronze gate failure được gán Bronze.
- [x] **P1** Phân biệt Bronze gate, Silver execution/validation và Gold validation/publication.
- [x] **P2** Giữ result schema tương thích; chỉ sửa attribution/status stage, không đổi top-level result contract.

**Test**

- [x] **P1** Bronze gate failure trả `failed_stage=bronze`; Silver failure trả `failed_stage=silver`; Gold failure trả `failed_stage=gold`.
- [x] **P2** Test stage event và stage result không mâu thuẫn với top-level `failed_stage`.

**Điều kiện hoàn tất**

- [x] Report/log xác định đúng stage trong ba failure cases.
- [x] Reporter/CLI contract không đổi; targeted runner tests pass.

---

### T03 — Chốt snapshot và publication contract

**Ưu tiên:** P0  
**Dependency:** T00  
**Mục tiêu:** Đảm bảo dbt và task Gold độc lập xử lý đúng một snapshot, không trộn dữ liệu cũ/mới.

**Implement/design**

- [x] **P0** Chốt snapshot ID lifecycle: mỗi Bronze attempt có ID riêng; Python Bronze pipeline tạo/persist ID; retry Bronze tạo ID mới; retry dbt dùng ID của Bronze attempt đã qua gate.
- [x] **P0** Chốt Python pipeline tạo ID và ghi parent manifest trước khi load; Airflow nhận ID từ report/XCom.
- [x] **P0** Chốt recovery boundary: dbt task retry trong cùng DAG run dùng lại snapshot ID đã qua gate khi lease còn hợp lệ; DAG run mới hoặc lease bị mất thì chạy lại Bronze với snapshot ID mới, không resume snapshot cũ.
- [x] **P0** Implement Python recovery interface: `--recovery-snapshot-id` đọc lại target lineage từ manifest; chỉ nhận `BRONZE_READY` với đúng `lease_owner_id`, sau đó gate xác nhận đủ targets và strict-zero.
- [ ] **P0** Wire Airflow XCom/task retries tới recovery interface và truyền snapshot lineage sang dbt Silver/Gold; thuộc T05/T07.
- [x] **P0** Tạo manifest riêng, bền vững, gồm parent và đủ target entries được tạo trước khi load; ánh xạ snapshot ID tới run/load IDs, kết quả và publication status từng target.
- [x] **P0** Giữ Bronze per-table publisher; lỗi giữa targets phải để snapshot FAILED và không khởi chạy dbt; retry full nạp lại cả 7 targets.
- [x] **P0** Không thay đổi row schema Bronze để lưu snapshot ID; dùng manifest để xác định lineage và target run/load IDs.
- [x] **P0** Chốt dbt chỉ đọc Bronze hiện hành khi manifest xác nhận đủ cả 7 targets publish thành công và không có rejected rows; Bronze historical selection không thuộc phase này.
- [x] **P0** Thực thi strict-zero tại `BronzeSnapshotGate`: chỉ nhận `SUCCESS`, yêu cầu `rows_rejected` hợp lệ bằng 0; rejected rows hoặc thiếu count đều chặn Silver.
- [x] **P0** Chốt field/status cụ thể trong manifest: parent `RUNNING/BRONZE_READY/FAILED`; target `PENDING/RUNNING/SUCCESS/FAILED`; lưu run/load IDs, counts, published, timestamps và lỗi. Trong recovery cùng DAG run, lease hợp lệ giữ quyền sở hữu Bronze current; nếu lease mất thì fail và không resume snapshot cũ.
- [x] **P0** Chốt dbt Silver candidate schema theo `<layer>_dbt_v<snapshot-id không dấu gạch>` để không xung đột Python; Gold phải đọc đúng candidate cùng snapshot.
- [x] **P0** Chốt dbt Gold candidate schema theo `<layer>_dbt_v<snapshot-id không dấu gạch>`; không promote Silver/Gold candidates trong migration trước parity/cutover.
- [x] **P0** Chốt dbt Gold đọc Silver dbt candidate trực tiếp qua `source_snapshot_id` + `silver_candidate_schema`; không đọc current pointer trong migration.
- [ ] **P0** Thiết kế cách dbt Gold xác thực candidate schema thuộc đúng snapshot và cách promoter nhận candidate schema.
- [ ] **P0** Thiết kế custom dbt materialization tạo candidate relations mà chưa promote; thiết kế explicit promote operation chỉ chạy sau dbt tests và validation.
- [x] **P0** Chốt tách promote operation khỏi dbt model build; Airflow gọi Python promotion service/CLI sau khi tests/validation đạt.
- [x] **P0** Chốt interface CLI riêng (không phải `--stage gold`): `ready` nhận `layer`, `source_snapshot_id`, `candidate_schema`, `dbt_invocation_id`, xác thực/ghi READY nhưng không đổi pointer; `cutover` là thao tác riêng sau parity/sign-off và mới cập nhật pointer chung.
- [x] **P0** Chốt cutover yêu cầu `approved_by` + `approval_reference`; lưu approval cùng snapshot/candidate invocation IDs trong audit, thiếu sign-off thì fail closed.
- [x] **P0** Chốt cutover atomic cho hai layer: chỉ đổi Silver/Gold pointers khi cả hai candidate READY thuộc cùng snapshot và approval hợp lệ; update pointer + audit trong cùng transaction.
- [ ] **P0** Implement `ready` CLI + candidate-ready audit registry; xác thực manifest, dbt validation, candidate completeness/lineage/strict-zero và không nhận credentials qua command-line.
- [ ] **P0** Implement `cutover` CLI, nối publisher service hiện tại và đổi pointer trong transaction sau khi có approval/sign-off hợp lệ.
- [x] **P0** Chốt promoter tự xác thực manifest, candidate schema, snapshot lineage, validation/rejection trước atomic update; sai điều kiện thì pointer không đổi.
- [x] **P0** Tạo PostgreSQL dbt validation registry và API ghi/đọc bằng chứng theo invocation, layer, snapshot, candidate schema; mọi test không ở trạng thái `pass` đều fail-closed.
- [x] **P1** Chốt registry chỉ lưu summary và SHA-256 theo invocation; không lưu từng dòng test/message trong warehouse.
- [ ] **P0** Wire validator đọc `run_results.json` sau dbt build; promoter dùng `invocation_id` từ XCom để tra cứu đúng bằng chứng trong registry trước khi promote.
- [ ] **P0** Thiết kế promote command/service input/output cụ thể và transaction/audit implementation.
- [x] **P1** Chốt quy tắc version candidate gắn với `source_snapshot_id`; giữ tương thích với Silver/Gold current pointer hiện có.
- [x] **P1** Giữ published Gold `gold_version` theo format tuần tự `vNNN`; candidate schema và pointer `source_snapshot_id` mới mang lineage snapshot.
- [x] **P1** Chốt schema naming convention: `silver_dbt_v<snapshot-id-without-hyphens>` và `gold_dbt_v<snapshot-id-without-hyphens>`.
- [x] **P1** Chốt không tự động cleanup candidate trong phase; chỉ dọn thủ công sau khi xác nhận không còn cần; retention tự động dài hạn để sau cutover.
- [x] **P1** Chốt metadata XCom: `source_snapshot_id` và `silver_candidate_schema` (kèm status/report reference nếu cần); không truyền dataset.
- [x] **P0** Chốt policy ngăn nhiều pipeline writers chạy đồng thời: tối đa một DAG run và Airflow/CLI cùng lấy durable PostgreSQL lease xuyên suốt pipeline; nếu lease đang được giữ thì lần chạy mới dừng rõ ràng trước khi ghi. `max_active_runs=1` không thay thế lock cho CLI.
- [x] **P1** Chốt retry/recovery behavior trong giới hạn current-only: Bronze lỗi/partial thì full retry với ID mới; dbt task retry trong cùng DAG run dùng ID đã qua gate; DAG run mới không resume snapshot cũ.
- [ ] **P1** Implement và test recovery wiring theo policy; nếu Bronze thất bại giữa các target thì không chạy dbt trên tập Bronze chưa qua gate.

**Test/design review**

- [x] **P0** PostgreSQL integration test xác nhận parent/target manifest, lineage run/load, BRONZE_READY gate, rejected rows và incomplete targets.
- [x] **P0** PostgreSQL integration test xác nhận lease conflict, renewal, stale-owner takeover, từ chối owner cũ và release đúng owner.
- [x] **P0** Unit/PostgreSQL integration xác nhận validation registry ghi nhận pass/fail, kiểm tra đúng invocation/candidate và từ chối bằng chứng thiếu hoặc thất bại.
- [ ] **P0** Test Bronze retry tạo snapshot ID mới; dbt task retry trong cùng DAG run tiếp tục dùng ID của Bronze attempt thành công; DAG run mới chạy lại Bronze.
- [ ] **P0** Mô tả được luồng success, retry, Silver failure và Gold failure mà không trộn snapshot trong current-only model.
- [ ] **P0** Test promoter từ chối manifest/candidate sai hoặc incomplete, không đổi current pointer.
- [x] **P0** Unit/PostgreSQL integration xác nhận recovery đọc metadata từ persistent store và từ chối lease owner khác; không phụ thuộc file cục bộ.
- [ ] **P1** Ghi rõ giới hạn: Bronze cũ không được cam kết tái xử lý sau khi Bronze hiện hành đã được thay mới.

**Điều kiện hoàn tất**

- [ ] Có contract version được review trước khi bắt đầu T04/T05.
- [ ] Biết rõ Gold độc lập lấy và kiểm tra input Silver ở đâu.

---

### T04 — Tạo dbt project và khai báo nguồn

**Ưu tiên:** P0  
**Dependency:** T03  
**Mục tiêu:** dbt kết nối PostgreSQL an toàn và nhận diện đúng Bronze inputs.

**Implement**

- [x] **P0** Chọn/pin dbt Core `1.11.17` và PostgreSQL adapter `1.11.0` trong `requirements-dbt.txt`; đã xác nhận tương thích Python 3.11.9 bằng dependency resolution/install riêng.
- [x] **P0** Tạo project `dbt/`, khai báo 7 Bronze tables thành sources; `dbt parse` nhận đủ 7 sources.
- [x] **P0** Profile mẫu chỉ đọc `POSTGRES_*` từ environment; không commit password. dbt không tự load `.env`; credentials phải được set ngoài profile.
- [x] **P1** Tạo selectors `silver` và `gold`; selectors sẽ chọn model sau khi T05 tạo model/tag tương ứng.
- [x] **P1** Local Windows profile tách khỏi project/repo (`%USERPROFILE%\\.dbt\\profiles.yml`); Airflow/Linux runtime để T07/future.

**Test**

- [x] **P0** Chạy `dbt debug` với PostgreSQL local; connection test pass.
- [x] **P1** Chạy `dbt parse` và `dbt ls --selector silver`; parse/source resolution pass, selector hợp lệ và hiện chưa có model nodes (T05 sẽ thêm).
- [x] **P1** Profile mẫu dùng environment variables; không chứa secret.

**Điều kiện hoàn tất**

- [x] dbt truy cập được PostgreSQL đã cấu hình.
- [x] Bronze sources được xác nhận bằng schema `bronze` và bảy tên bảng required.

---

### T05 — Migrate Silver và đối chiếu

**Ưu tiên:** P0  
**Dependency:** T03, T04  
**Mục tiêu:** Chuyển sáu Silver outputs sang dbt mà không làm thay đổi contract ngoài ý muốn.

**Implement**

- [ ] **P0** Lập mapping từng Python Silver transform sang một dbt model hoặc SQL test.
- [ ] **P0** Tạo Silver models theo dependency order.
- [ ] **P0** Áp dụng snapshot filter theo T03.
- [ ] **P1** Thêm not-null, unique, relationship và rule/business tests phù hợp.
- [ ] **P0** Dùng custom dbt materialization để build Silver vào candidate version; chưa promote ở bước tạo model.
- [ ] **P0** Chỉ gọi promote operation sau khi tất cả Silver models và dbt tests/validation thành công; cập nhật current pointer nguyên tử.
- [ ] **P1** Bảo đảm mọi Silver rejection đều fail candidate theo strict-zero; không promote nếu có rejected row.
- [ ] **P1** Giữ Python Silver làm baseline trong migration; không cho hai implementation cùng publish vào production.

**Test**

- [ ] **P0** So sánh row counts, schema, keys, rejected/invalid cases giữa Python và dbt trên cùng snapshot.
- [ ] **P1** So sánh các KPI/aggregates liên quan tới Silver.
- [ ] **P1** Test dbt failure không promote candidate và không làm đổi current Silver.
- [ ] **P1** Test rerun cùng snapshot không nhân đôi dữ liệu.

**Điều kiện hoàn tất**

- [ ] Sáu Silver outputs đạt parity trên cùng snapshot: schema/grain/keys, row counts, business-key data comparison và KPI; mọi sai khác có chủ ý được ghi nhận/chấp thuận.
- [ ] Tests chặn dữ liệu không hợp lệ trước khi publish.

---

### T06 — Migrate Gold, bảo vệ publication và xử lý Gold độc lập

**Ưu tiên:** P0  
**Dependency:** T03, T05  
**Mục tiêu:** Tạo Gold bằng dbt, chạy được riêng theo Silver snapshot và giữ nguyên Gold version tốt khi có lỗi.

**Implement**

- [ ] **P0** Tạo dimensions và `fact_sales` với grain/key/relationships tương thích.
- [ ] **P0** Áp dụng snapshot filter để mọi Gold model dùng cùng Silver snapshot.
- [ ] **P0** Dùng custom dbt materialization để build Gold vào candidate version; không ghi trực tiếp vào schema đang phục vụ.
- [ ] **P0** Chỉ gọi promote operation sau khi Gold models, dbt tests và validation thành công; cập nhật current pointer nguyên tử.
- [ ] **P1** Thêm tests cho grain, unique/not-null keys, relationships, orphan records và KPI rules.
- [ ] **P1** Áp dụng strict-zero cho dbt Silver/Gold validation; bất kỳ rejection/failed data test nào cũng chặn promote.
- [ ] **P0** Trong migration, dùng Python Gold chỉ làm baseline qua full legacy pipeline/isolated comparison; không dùng đường Python `--stage gold` đang thiếu Silver metadata.
- [ ] **P0** Sau khi dbt Gold đạt parity và cutover, deprecate/disable Python `--stage gold`; cập nhật CLI help/README để dbt là đường chạy độc lập được hỗ trợ.
- [ ] **P1** Đảm bảo Airflow chỉ cần truyền snapshot reference, không cần đẩy sáu bảng result qua XCom.

**Test**

- [ ] **P0** Chạy dbt Gold độc lập từ một Silver snapshot đã publish.
- [ ] **P0** Thiếu/sai snapshot phải fail trước khi publish.
- [ ] **P0** Gold candidate lỗi giữ nguyên current Gold pointer.
- [ ] **P1** So sánh schema, grain, keys, row counts, business-key data và KPI với Python Gold trên cùng snapshot; ghi nhận/chấp thuận mọi sai khác có chủ ý.

**Điều kiện hoàn tất**

- [ ] Trong migration, Python Gold baseline không cạnh tranh ghi đè dbt candidate/current production.
- [ ] Sau parity/cutover, dbt là đường chạy Gold độc lập được hỗ trợ; Python `--stage gold` không còn được quảng bá như đường chạy hợp lệ.
- [ ] Không còn CLI/README quảng bá đường Python standalone Gold bị thiếu metadata.
- [ ] Power BI vẫn đọc đúng current Gold relation.

---

### T07 — Tạo Airflow DAG

**Ưu tiên:** P1  
**Dependency:** T01, T02, T03, T05, T06  
**Mục tiêu:** Kết nối các entry points đã ổn định thành luồng có thứ tự.

**Implement**

- [ ] **P1** Tạo DAG cho Bronze CLI → dbt Silver candidate/tests → promote Silver → dbt Gold candidate/tests → promote Gold.
- [ ] **P1** Truyền snapshot ID/artifact reference nhỏ giữa tasks; không truyền dataset.
- [ ] **P1** Dùng exit status và report của CLI/dbt để quyết định task success/failure.
- [ ] **P1** Kiểm tra report/rejected count và chặn downstream/promote nếu có rejected rows, kể cả khi CLI exit code là 0 cho `SUCCESS_WITH_REJECTIONS`.
- [ ] **P1** Cấu hình dependencies để Gold không chạy sau khi Silver fail.
- [ ] **P1** Tạo DAG-level lease lifecycle: acquire bằng `dag_id/run_id`, renew khi task bắt đầu/kết thúc, pass owner qua `--lease-owner-id`, và release cả khi DAG success/failure.
- [x] **P2** DAG chỉ chạy thủ công trong phase này; không cấu hình schedule/timezone.
- [x] **P2** Giới hạn tối đa một DAG run đồng thời; mọi CLI/Airflow writer phải lấy shared lock theo T03.
- [ ] **P2** Trước khi bật schedule, chốt tần suất/giờ, timezone và catchup.
- [x] **P1** Đo runtime từng task và đặt timeout riêng có safety margin; timeout không được dẫn tới promote candidate hoặc giữ lease vĩnh viễn.
- [x] **P1** Chỉ retry lỗi hạ tầng tạm thời tối đa 2 lần với delay tăng dần; không retry tự động lỗi dữ liệu/model hoặc lock conflict.
- [ ] **P2** Bảo đảm credentials lấy từ connection/secret storage khi chọn runtime.

**Test**

- [ ] **P1** Test logic task/dependency và propagation của success/failure.
- [ ] **P1** Test XCom chỉ chứa metadata nhỏ.
- [ ] **P2** Parse DAG bằng Airflow trong runtime được hỗ trợ khi runtime được chọn.

**Điều kiện hoàn tất**

- [ ] DAG source phản ánh đúng thứ tự Bronze → Silver → Gold.
- [ ] Airflow task không lặp lại ETL logic đã nằm trong Python/dbt.
- [ ] **Lưu ý:** chạy scheduler thật và parse/integration test bằng runtime Linux/managed Airflow chưa nằm trong công việc Windows hiện tại; xem Mục 5.

---

### T08 — Reliability, CI, parity và cutover

**Ưu tiên:** P1  
**Dependency:** T01, T02, T05, T06, T07  
**Mục tiêu:** Chứng minh luồng mới có thể retry, recover và chuyển đổi an toàn.

**Implement/test**

- [ ] **P1** Kiểm thử lỗi ở Bronze, Silver, Gold và publish; xác nhận stage/report/alert đúng.
- [ ] **P1** Kiểm thử rerun và retry không tạo duplicate hoặc thay đổi current pointer sai.
- [ ] **P1** Xác nhận lỗi transient được retry tối đa 2 lần; rejected rows, validation/dbt failure và lock conflict không retry.
- [ ] **P1** Đo Bronze/dbt/promote runtime và xác nhận task timeout; timeout không promote candidate, lease được release hoặc tự hết hạn an toàn.
- [ ] **P1** Kiểm thử hai run chồng lấn; xác nhận không ghi đè snapshot/candidate.
- [ ] **P1** Chạy unit lane không database và PostgreSQL integration lane có database trong CI.
- [ ] **P1** Đối chiếu Python và dbt output trên cùng snapshot: schema/grain/keys, row counts, business-key data và KPI; sai khác có chủ ý phải được ghi nhận/chấp thuận.
- [x] **P1** Chốt cutover gate: chỉ sau parity cùng snapshot, dbt tests/validation đạt, Power BI smoke test và owner sign-off mới promote dbt Gold/current pointer và deprecate Python Gold.
- [ ] **P2** Cập nhật README, runbook, rollback instructions và CLI deprecation notes.

**Điều kiện hoàn tất**

- [ ] Các test acceptance của T01–T07 đều có bằng chứng chạy.
- [ ] Có rollback path và không mất phiên bản Gold trước đó khi candidate fail.
- [ ] Người vận hành biết xem task, report và đúng log khi pipeline fail.

## 4. Các vấn đề cần chốt trước khi tạo tickets implementation

Các quyết định đã thống nhất và các chi tiết còn cần thiết kế trước khi bắt đầu implementation:

1. **Snapshot source/metadata — đã chốt current-only, manifest riêng và per-table Bronze publish:** dbt đọc Bronze hiện hành sau gate; không hỗ trợ tái xử lý Bronze lịch sử trong phase này. Manifest có parent `RUNNING`/`BRONZE_READY`/`FAILED` và per-target state, liên kết với ingestion run/load audit hiện có; không thêm `snapshot_id` vào từng Bronze row. Bronze chỉ `READY` khi đủ bảy targets publish thành công và không có rejected rows. Nếu partial load xảy ra, không rollback Bronze; retry full trước khi chạy dbt.  
   *Còn cần implement trong T05/T07:* truyền snapshot ID qua XCom, wiring retry của dbt tasks và gắn lineage vào dbt Silver/Gold candidates. Python manifest recovery đã ràng buộc snapshot với cùng lease owner; DAG run mới không resume snapshot cũ, lease mất thì dừng an toàn.
2. **Atomic publication — đã chốt custom dbt materialization, Python promoter và dùng pointer chung:** tái sử dụng `silver.silver_current_pointer` và `gold.gold_current_pointer`; candidate schemas là `silver_dbt_v<snapshot-id-without-hyphens>` và `gold_dbt_v<snapshot-id-without-hyphens>`; Gold dbt đọc Silver candidate trực tiếp bằng snapshot/schema reference; published `gold_version` giữ format tuần tự `vNNN`. Promoter tự kiểm tra manifest/candidate/validation trước atomic update. Trong migration không promote trước cutover/parity. Không tự động xóa candidate trong phase; cleanup thủ công sau xác nhận.  
   *Còn cần thiết kế trong T03:* promote command/service input/output và transaction implementation.
3. **Python standalone Gold — đã chốt:** giữ Python Gold làm baseline qua full legacy pipeline trong migration; sau khi dbt đạt parity/cutover thì deprecate standalone Python `--stage gold` và cập nhật tài liệu.
4. **Full/incremental — đã chốt:** dùng full refresh trong phase này; không coi `--mode incremental` hiện có là incremental thật. Watermark/change tracking, update/delete handling và incremental merge được hoãn sang future scope.
5. **Rejected rows — đã chốt strict-zero:** bất kỳ rejected row nào cũng chặn publish và task downstream; giữ row trong quarantine để điều tra. Airflow phải kiểm tra report/count, không chỉ dựa vào CLI exit code.
6. **Schedule — đã chốt cho phase này:** DAG chỉ chạy khi trigger thủ công; chưa bật schedule. Trước khi bật lịch cần chốt tần suất/giờ, timezone và catchup. Retry policy đã chốt; timeout policy đã chốt là đo baseline riêng từng task rồi cấu hình safety margin.
7. **Concurrency — đã chốt single global writer + PostgreSQL lease:** tối đa một DAG run; Airflow giữ lease xuyên suốt DAG và CLI dùng chung; lock conflict fail-fast. TTL ban đầu 15 phút, heartbeat 60 giây; CLI standalone acquire/renew/release, còn Airflow dùng owner `dag_id/run_id` qua `--lease-owner-id`.
   *Còn cần implement:* Airflow DAG-level acquire/release/renew callbacks/tasks trong T07; PostgreSQL store, expiry takeover, CLI integration và publish guards đã có.
8. **Cutover — đã chốt gate:** cùng snapshot parity (schema/grain/key/row counts/business-key data/KPI), dbt tests/validation pass, Power BI smoke test, owner sign-off; sau đó promote dbt Gold và deprecate Python `--stage gold`.

## 5. Các lưu ý chưa triển khai trong phase hiện tại

- **Airflow runtime trên Windows:** không cài Linux VM hoặc dựng scheduler thật trong phạm vi hiện tại. Có thể chuẩn bị DAG source trên Windows, nhưng trước khi chạy thật cần chọn Docker Desktop/WSL2 Linux containers hoặc Airflow service bên ngoài. Quyết định này được hoãn.
- **Airflow production operations:** HA, worker scaling, SSO, secret backend production, alert integrations và deployment hardening chưa thuộc phase này.
- **SQL Server auth từ container:** xác minh kết nối/network/ODBC và Windows Authentication/Kerberos hoặc SQL Authentication khi runtime được chọn; không mặc định cấu hình local hiện tại sẽ dùng được từ Linux container.
- **Mở rộng ngoài Sales:** Customer, Production/Inventory, Purchasing/Supplier và thay đổi Power BI ngoài việc giữ contract hiện tại chưa nằm trong scope.
- **Bronze historical backfill:** không nằm trong phase này; current-only nghĩa là không cam kết đọc lại một Bronze snapshot cũ sau khi bảng Bronze hiện hành được thay mới.
- **Incremental extraction:** không nằm trong phase này. Hiện extractor vẫn đọc toàn bảng; muốn incremental cần thiết kế watermark/change tracking, xử lý update/delete và kiểm thử recovery riêng.
- **Production schedule/catchup:** chưa bật lịch production cho tới khi T00 chốt schedule và T08 hoàn thành test retry/cutover.
- **Đầu ra của task này là code/DAG/dbt project và test evidence; việc vận hành Airflow thật được để lại cho phase/runtime decision sau.**

