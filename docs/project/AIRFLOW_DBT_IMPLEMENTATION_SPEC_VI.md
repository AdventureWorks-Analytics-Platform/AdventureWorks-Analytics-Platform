# Specification: Airflow và dbt cho AdventureWorks Analytics Platform

**Trạng thái:** Draft để review trước khi breakdown thành implementation tasks  
**Ngày:** 2026-12-03  
**Phạm vi:** Sales Performance pipeline hiện tại

Implementation checklist có thứ tự dependency, mức ưu tiên, test và các câu hỏi cần chốt được ghi tại [AIRFLOW_DBT_TASK_BREAKDOWN_VI.md](./AIRFLOW_DBT_TASK_BREAKDOWN_VI.md).

## 1. Mục tiêu

Chuẩn bị chuyển pipeline hiện tại sang mô hình:

- Python tiếp tục extract dữ liệu từ SQL Server và publish vào Bronze.
- dbt thực hiện các biến đổi Silver và Gold trong PostgreSQL.
- Airflow điều phối thứ tự chạy, lịch chạy, trạng thái, retry và thông báo.
- Power BI tiếp tục đọc các bảng Gold theo contract hiện tại.

Tài liệu này xác định hướng kiến trúc, thứ tự công việc, điều kiện nghiệm thu và các quyết định còn mở. Đây chưa phải hướng dẫn triển khai từng dòng code.

## 2. Trạng thái hiện tại

Luồng canonical hiện tại được tạo trong `App` và `PipelineRunner`:

```text
SQL Server
  -> Python Bronze jobs
  -> Python SalesSilverJob
  -> Python SalesGoldJob
  -> Power BI
```

Các thành phần đáng giữ lại trong giai đoạn chuyển đổi:

- Bronze ingestion, staging, audit, checkpoint, quarantine và retry.
- Bronze/Silver snapshot gates và các identity hiện có.
- Silver/Gold candidate publication, validation và cơ chế giữ phiên bản tốt gần nhất.
- Operational CLI để chạy thủ công và hỗ trợ xử lý sự cố.

Tham chiếu: [PipelineRunner](../../src/app/pipeline_runner.py), [BronzeToSilverPipeline](../../src/app/bronze_to_silver_pipeline.py), [Sales Gold job](../../src/features/Sales_Performance/jobs/sales_gold_job.py).

## 3. Quyết định kiến trúc đề xuất

### 3.1 Phân chia trách nhiệm

**Python**

- Làm nhiệm vụ extract từ SQL Server và publish dữ liệu Bronze.
- Tiếp tục sở hữu connector, retry, audit, checkpoint và các nghiệp vụ ingestion dùng chung.
- CLI vẫn là entry point để chạy thủ công; Airflow sẽ gọi CLI cho bước Bronze.

**dbt**

- Đọc dữ liệu Bronze từ PostgreSQL.
- Tạo và kiểm tra các model Silver.
- Tạo và kiểm tra các model Gold.
- Không chạy song song với Python để ghi vào cùng bảng Silver/Gold trong pipeline canonical.

**Airflow**

- Chạy Bronze ingestion, dbt Silver, dbt Gold và bước xác nhận/publish theo dependency.
- Quản lý lịch, log, trạng thái, retry và alert.
- Không thay thế các phép biến đổi dữ liệu của Python/dbt.

### 3.2 Luồng mục tiêu

```text
Airflow DAG
  1. Bronze ingestion: gọi Python CLI
  2. Silver: dbt build candidate và chạy tests
  3. Promote Silver sau khi tests/validation đạt
  4. Gold: dbt build candidate và chạy tests trên Silver snapshot đã chọn
  5. Promote Gold sau khi tests/validation đạt
  6. Báo trạng thái và cảnh báo nếu cần
```

Gold là task riêng, phụ thuộc vào Silver thành công. Nếu Gold lỗi thì có thể chạy lại riêng Gold, miễn là task đó có thể xác định và đọc đúng snapshot Silver.

## 4. Hợp đồng dữ liệu và vận hành bắt buộc

### 4.1 Snapshot và lineage

- **Đã chốt:** phase này dùng Bronze current-only. dbt đọc Bronze hiện hành sau khi Bronze gate thành công; không cam kết tái chạy Silver từ Bronze snapshot lịch sử sau khi Bronze đã được thay mới.
- Mỗi lần chạy vẫn cần snapshot identity rõ ràng để truy vết kết quả Bronze hiện hành tới Silver và Gold version tương ứng.
- **Đã chốt retry identity/recovery:** mỗi lần thử full Bronze có snapshot ID mới; Bronze retry không tái sử dụng ID của attempt thất bại. Nếu Bronze đã qua gate nhưng dbt lỗi, task retry trong **cùng Airflow DAG run** dùng lại snapshot ID thành công. Nếu DAG run kết thúc thất bại rồi được chạy lại bằng DAG run mới, phải chạy Bronze lại và tạo snapshot ID mới; không resume snapshot cũ xuyên DAG runs.
- **Đã chốt ID origin:** Python Bronze pipeline tạo snapshot ID và ghi manifest parent trước khi load targets; report trả ID cho Airflow để truyền metadata đó sang dbt.
- **Đã implement một phần T03:** lưu metadata trong `bronze.pipeline_snapshot_manifest` (bản ghi cha) và `bronze.pipeline_snapshot_target` (một bản ghi/target); parent lưu `lease_owner_id`, target lưu trạng thái, `run_id`/`load_id`, row counts, trạng thái publish và lỗi. Schema hiện có `RUNNING/BRONZE_READY/FAILED` ở cha và `PENDING/RUNNING/SUCCESS/FAILED` ở target. Python CLI có thể nhận `--recovery-snapshot-id`, đọc lại manifest và chỉ cho recovery khi snapshot `BRONZE_READY` thuộc cùng lease owner; Airflow XCom/task wiring còn thuộc T07.
- **Đã chốt:** `snapshot_id` chỉ lưu ở manifest/audit metadata, không thêm cột vào từng Bronze row; manifest map từng target tới run/load IDs.
- **Đã chốt Bronze_READY gate:** manifest chỉ cho phép dbt chạy khi đủ cả bảy Bronze targets đã publish thành công và `rows_rejected = 0`; target thiếu, failed hoặc có rejected row đều chặn downstream.
- **Đã chốt manifest lifecycle:** parent bắt đầu `RUNNING`, chuyển sang `BRONZE_READY` chỉ sau khi đủ bảy target entries thành công/0 rejected; mọi lỗi hoặc partial load thành `FAILED`, không được dbt sử dụng. Bronze retry tạo manifest parent mới. Bronze gate hiện từ chối cả rejected rows và rejected count bị thiếu/không hợp lệ.
- **Đã chốt Bronze publication:** tiếp tục publish từng bảng trong phase này, không thêm atomic Bronze candidate/pointer. Nếu một lần load lỗi giữa các targets, manifest FAILED và dbt bị chặn; phải full rerun đủ bảy targets trước khi tiếp tục. Không cam kết rollback Bronze về bộ trước đó.
- **Đã chốt và implement lease contract:** bảng `bronze.pipeline_writer_lease` giữ một lease global với owner, heartbeat và expiry. TTL ban đầu là 15 phút (`pipeline_writer_lease_ttl_seconds`), heartbeat 60 giây (`pipeline_writer_lease_heartbeat_seconds`); sẽ tinh chỉnh sau khi đo runtime/queue delay. CLI độc lập tự acquire/renew/release; Airflow sẽ dùng `dag_id/run_id` làm owner ổn định và truyền `--lease-owner-id` cho từng CLI task, không tự release lease của DAG. Lease hết hạn có thể được owner mới nhận lại; writer cũ phải fail ở guard trước lần publish/ghi tiếp theo. `max_active_runs=1` không thay thế shared lock cho CLI. Việc Airflow DAG tự acquire/release ở đầu/cuối DAG còn thuộc T07.
- **Đã chốt recovery boundary:** chỉ retry dbt task trong cùng DAG run, với cùng `snapshot_id` và lease của DAG run còn hợp lệ. Nếu lease bị mất hoặc DAG run đã kết thúc, không tiếp tục dùng snapshot đó; chạy DAG run mới sẽ thực hiện Bronze lại. Vì vậy không cần xác minh để resume Bronze current từ một DAG run cũ.
- Không giả định rằng metadata trong report CLI tự động trở thành cột hoặc bộ lọc trong các bảng Bronze. Việc này cần được xác nhận trong thiết kế/kiểm thử.
- Airflow XCom chỉ truyền metadata nhỏ, ví dụ snapshot ID, status hoặc đường dẫn report. Không truyền DataFrame hoặc các lô dữ liệu lớn.
- Metadata cần được lưu bền vững ở database/audit hoặc object storage dùng chung, không chỉ ở ổ đĩa tạm của một worker.

### 4.2 Silver và Gold publication

- dbt phải tạo candidate output và chạy tests/validation trước khi output trở thành phiên bản đang phục vụ Power BI.
- Nếu candidate thất bại, phiên bản tốt trước đó tiếp tục được dùng.
- **Đã chốt:** dùng custom dbt materialization để tạo candidate Silver/Gold có version; một promote operation riêng cập nhật current pointer nguyên tử chỉ sau khi models, dbt tests và validation thành công.
- **Đã chốt:** tái sử dụng `silver.silver_current_pointer` và `gold.gold_current_pointer`; candidate Gold của dbt dùng namespace riêng trong giai đoạn migration và không promote trước khi parity/cutover được chấp thuận.
- **Đã chốt:** dbt Silver candidate cũng dùng namespace riêng trong giai đoạn migration để so sánh không đè lên candidate Python cùng snapshot.
- **Đã chốt:** dbt candidate schema/identity gắn với `source_snapshot_id` để lineage rõ và nhận diện rerun cùng snapshot; `gold_version` sau promote vẫn tuần tự `vNNN` để giữ contract hiện tại.
- **Đã chốt:** dbt chỉ build/test candidate; Airflow gọi **CLI candidate-ready riêng** sau validation. CLI nhận layer, `source_snapshot_id`, `candidate_schema` và `dbt_invocation_id`; tự xác thực manifest, validation registry và candidate rồi ghi trạng thái/audit `READY`, không đổi pointer chung trong parity. Không tạo dbt-specific current pointers vì Gold đọc Silver candidate theo snapshot/schema trực tiếp. Sau parity, Power BI smoke test và owner sign-off, một CLI cutover riêng mới dùng publisher service hiện tại để cập nhật **cả Silver và Gold pointer trong cùng PostgreSQL transaction**; hai candidates phải thuộc cùng `source_snapshot_id` và cùng được xác nhận `READY`. Cutover bắt buộc lưu `approved_by` và `approval_reference` trong audit; thiếu sign-off thì từ chối. Không dùng Python `--stage gold` hiện tại làm promote command và không nhân đôi publication logic trong dbt macro.
- **Đã chốt promoter guard:** Python promoter tự kiểm tra manifest, candidate completeness, source snapshot lineage, dbt validation và zero rejected rows; validation fail thì current pointer/version không đổi, không chỉ dựa vào XCom/exit code.
- **Đã chốt bằng chứng dbt validation (đã xác nhận):** registry bền vững `bronze.dbt_candidate_validation` lưu summary theo invocation: ID, layer, `source_snapshot_id`, candidate schema, model/test counts, trạng thái và SHA-256 của run-results. Không lưu từng dòng test/message trong warehouse; chi tiết vẫn ở `run_results.json`/log dbt. Validator chỉ ghi `PASSED` khi có model/test results và tất cả models thành công, tất cả tests có status `pass`; `warn`, `fail`, `error` hoặc `skipped` đều chặn promote. Promoter nhận invocation ID nhỏ qua Airflow nhưng phải tự đọc registry và xác minh đúng candidate/snapshot/invocation; không dựa riêng vào XCom hoặc trạng thái task.
- **Đã chốt candidate naming:** `silver_dbt_v<snapshot-id-without-hyphens>` và `gold_dbt_v<snapshot-id-without-hyphens>`; không promote hai pointer trong giai đoạn parity/migration. Sau cutover, promoter cập nhật pointer chung. `gold_version` public tiếp tục tuần tự `vNNN`.
- **Đã chốt input cho dbt Gold trong migration:** đọc trực tiếp Silver dbt candidate theo `source_snapshot_id` và `silver_candidate_schema`; Airflow chuyển metadata nhỏ qua XCom, Gold kiểm tra lineage thay vì đọc current pointer đang phục vụ Python.
- **Đã chốt:** không tự động xóa candidate trong phase; giữ phiên bản cũ để parity/debug/rollback, chỉ cleanup thủ công sau khi xác nhận không còn cần. Retention tự động dài hạn sẽ được quyết định sau cutover.
- Không ghi trực tiếp đè lên schema/bảng đang phục vụ Power BI. Tên schema cụ thể và promoter contract sẽ được chi tiết hóa trong task breakdown.
- Tên bảng, grain, key, kiểu dữ liệu và quan hệ mà Power BI sử dụng phải được giữ tương thích hoặc được migration có kế hoạch.

### 4.3 Trạng thái và rejected rows

- Airflow phải coi bất kỳ `rows_rejected > 0` nào là thất bại để chặn downstream/publish, kể cả khi CLI báo `SUCCESS_WITH_REJECTIONS`.
- **Đã chốt strict-zero:** bất kỳ rejected row nào cũng chặn candidate publish và task downstream; row vẫn được quarantine để điều tra.
- Vì CLI có thể trả exit code thành công cho `SUCCESS_WITH_REJECTIONS`, Airflow phải kiểm tra report/status/rejected counts thay vì chỉ dựa vào exit code.
- Task downstream không chạy nếu task upstream thất bại hoặc không publish được candidate hợp lệ.
- **Đã chốt retry policy:** chỉ retry lỗi hạ tầng tạm thời tối đa hai lần với delay tăng dần. Rejected rows, validation/dbt logic failures và lock conflict fail ngay; timeout từng task sẽ đặt sau khi đo runtime thực tế.
- **Đã chốt timeout policy:** đo baseline Bronze/dbt/promote riêng và đặt timeout có safety margin; timeout không được promote candidate hoặc giữ writer lease vĩnh viễn.

### 4.4 Bảo mật và kết nối

- Không truyền credentials qua XCom, command-line arguments hoặc report artifacts.
- Khi triển khai Airflow, lưu credentials bằng Airflow Connections hoặc secret backend phù hợp.
- Airflow metadata database tách biệt về vai trò với warehouse database.
- Cấu hình kết nối phải phân biệt rõ chạy trên máy Windows, trong container và trong môi trường triển khai.
- Local Windows dùng dbt project tại `dbt/`, profile mẫu `dbt/profiles.yml.example` được copy ra `%USERPROFILE%\.dbt\profiles.yml`; profile đọc cùng biến `POSTGRES_*` nhưng dbt không tự load file `.env` của Python. Set biến môi trường trong session/secret manager; không đưa password vào profile mẫu hoặc Git. Airflow/runtime Linux vẫn là cấu hình tương lai, chưa được dựng trong phase T04.

## 5. Workstreams và thứ tự thực hiện

### Workstream 1 — Chốt boundary và snapshot contract

**Mục tiêu:** Xác định chính xác Python, dbt và Airflow chịu trách nhiệm phần nào trước khi di chuyển logic.

**Công việc**

1. Chốt Python chỉ phụ trách source extraction và Bronze trong pipeline mục tiêu.
2. Lập source-to-target mapping cho 6 Silver outputs và 6 Gold outputs hiện tại.
3. Chốt identity cần truyền qua Bronze → Silver → Gold.
4. Chốt vị trí lưu metadata để task khác/worker khác có thể truy cập.
5. Xác định cách duy trì candidate validation và atomic publication cho Silver/Gold.
6. Giữ Python Silver/Gold làm baseline qua full legacy pipeline trong giai đoạn parity; sau khi dbt đạt parity và cutover, deprecate Python stage commands không còn được hỗ trợ, đặc biệt standalone `--stage gold`.

**Điều kiện hoàn tất**

- Có mapping model, grain, keys, dependencies và tên quan hệ cần tương thích với Power BI.
- Có contract xác định dbt chọn đúng dữ liệu của một snapshot.
- Có quyết định rõ về candidate/publish và rollback.
- Không còn giả định rằng chỉ truyền snapshot ID là đủ để tái tạo snapshot.

### Workstream 2 — Tạo dbt project và migrate Silver

**Mục tiêu:** Tạo dbt project kết nối PostgreSQL và chuyển đổi Silver từng phần.

**Công việc**

1. Tạo dbt project và profile cho PostgreSQL; quản lý credentials ngoài source control.
2. Khai báo Bronze tables là dbt sources.
3. Tạo Silver models theo dependency order hiện tại.
4. Thêm dbt tests cho not-null, uniqueness, relationships và các rule nghiệp vụ phù hợp.
5. So sánh kết quả dbt với output Python Silver trên cùng input/snapshot.
6. Chạy candidate Silver qua validation trước khi publish.

**Điều kiện hoàn tất**

- dbt có thể build Silver từ Bronze đã publish.
- Tests chạy được và chặn dữ liệu sai trước khi publish.
- Kết quả dbt khớp contract và rule của Python Silver trong phạm vi đã thống nhất.
- Có bằng chứng rerun không gây trùng dữ liệu hoặc làm hỏng phiên bản đang phục vụ.

### Workstream 3 — Migrate Gold và tách Gold thành bước độc lập

**Mục tiêu:** Xây Gold bằng dbt và cho phép chạy lại Gold riêng từ một Silver snapshot hợp lệ.

**Công việc**

1. Tạo dimension và fact models với đúng grain, keys và relationships hiện tại.
2. Thêm tests cho grain của `fact_sales`, khóa dimension, orphan references và các rule/KPI cần bảo toàn.
3. Đưa Gold output vào candidate/version riêng.
4. Chỉ cập nhật current pointer sau khi candidate qua toàn bộ validation.
5. Kiểm tra Gold có thể chạy lại từ một Silver snapshot đã publish mà không chạy lại Bronze/Silver.
6. **WS3-06 — Xử lý đường chạy Python Gold độc lập:** giữ Python Gold làm baseline qua full legacy pipeline trong migration; không dùng standalone `--stage gold` đang thiếu Silver metadata. Sau parity/cutover, deprecate/disable stage này và cập nhật CLI/README.

**Điều kiện hoàn tất**

- Gold task không chạy nếu Silver build hoặc tests thất bại.
- Gold build chỉ đọc snapshot Silver được chỉ định.
- Candidate lỗi không làm mất Gold version đang được Power BI sử dụng.
- Kết quả và KPI tương thích với output Python Gold trong phạm vi đã chốt.
- Có một đường chạy Gold độc lập được kiểm thử là dbt canonical.
- Python Gold chỉ được dùng làm baseline trong migration; standalone Python `--stage gold` không còn được quảng bá như đường chạy hợp lệ sau cutover.

### Workstream 4 — Tạo Airflow DAG

**Mục tiêu:** Để Airflow điều phối pipeline mới, còn CLI/dbt tiếp tục thực hiện công việc tương ứng.

**Công việc**

1. Tạo DAG gồm Bronze CLI → dbt Silver → dbt Gold → validate/publish.
2. Định nghĩa dependency để Gold chỉ chạy sau khi Silver thành công.
3. Chuyển snapshot ID/report reference giữa tasks bằng metadata nhỏ.
4. **Đã chốt cho phase này:** DAG chỉ chạy khi trigger thủ công, chưa bật schedule. Trước khi bật lịch cần chốt tần suất/giờ, timezone và catchup; timeout/retries cần được quyết định trước khi vận hành. Concurrency đã chốt single global writer (Airflow và CLI dùng chung lock).
5. Bảo đảm mỗi task dùng cùng config/environment và truy cập được database cần thiết.

**Điều kiện hoàn tất**

- Có thể chạy thủ công DAG và thấy trạng thái/log riêng của từng task.
- Task chạy lại được mà không cần chuyển dữ liệu bảng qua Airflow.
- Airflow thất bại đúng khi CLI/dbt trả lỗi hoặc candidate không được publish.

### Workstream 5 — Reliability, CI và cutover

**Mục tiêu:** Chứng minh pipeline an toàn khi retry, rerun và chuyển từ Python transforms sang dbt.

**Công việc**

1. Test lỗi giữa chừng ở Bronze, Silver, Gold và publish; kiểm tra retry/rerun.
2. Kiểm tra hai DAG runs không ghi đè snapshot/candidate của nhau.
3. Kiểm thử strict-zero rejected-row gate và alert/quarantine handling.
4. Phân loại đúng unit tests và database integration tests trong CI.
5. Chạy đối chiếu Python và dbt; chỉ cutover sau khi đạt parity.
6. Sau cutover, cập nhật runbook/README và quyết định deprecate Python Silver/Gold.
7. **WS5-07 — Sửa failure attribution:** xác định đúng stage gây lỗi trong result và logs. Bronze gate failure phải báo Bronze; lỗi Silver phải báo Silver; lỗi Gold phải báo Gold.
8. **WS5-08 — Sửa test lanes:** các test cần PostgreSQL phải được đánh dấu/chạy trong PostgreSQL integration lane, hoặc được đổi thành unit test thật sự bằng mocks. Xác nhận unit command chạy được khi không có database.

**Điều kiện hoàn tất**

- Unit tests có thể chạy offline; database tests được đánh dấu/chạy trong lane có database.
- Có integration evidence cho rerun, failure, publish preservation và snapshot selection.
- Power BI đọc được Gold mới mà không thấy trạng thái publish dở dang.
- **Đã chốt cutover gate:** so sánh Python/dbt trên cùng snapshot (schema, grain, keys, row counts, dữ liệu theo business key và KPI); mọi sai khác có chủ ý phải được ghi nhận/chấp thuận. Chỉ sau khi dbt tests/validation pass, Power BI smoke test thành công và owner sign-off mới promote dbt Gold/current pointer và deprecate Python standalone Gold.
- Có hướng rollback về phiên bản Gold trước đó.
- CI unit lane không cần PostgreSQL; PostgreSQL-dependent tests chạy trong lane có PostgreSQL và không bị bỏ sót.
- Failure result/log xác định đúng stage gây lỗi cho ít nhất các trường hợp Bronze gate, Silver và Gold.
- README/CLI không còn hướng dẫn một đường chạy standalone Gold chưa được hỗ trợ.

## 6. Các vấn đề hiện tại bắt buộc xử lý trong phase này

Các item dưới đây không còn là backlog tùy chọn; chúng thuộc scope của phase này và được theo dõi trong workstreams tương ứng:

1. **Test classification — WS5-08:** local chạy được `216 passed, 33 deselected` khi PostgreSQL đang bật, nhưng hai test `test_bronze_staging_schema.py` và `test_transactional_checkpoint.py` cần database mà chưa được phân loại vào integration lane. Sửa marker/lane hoặc mock database; nghiệm thu bằng unit run không có PostgreSQL và PostgreSQL integration run có chạy các test này.
2. **Python standalone Gold — WS3-06:** hiện chỉ truyền `source_snapshot_id`, trong khi gate cần metadata của đủ 6 Silver outputs. **Đã chốt:** Python Gold chỉ làm baseline qua full legacy pipeline trong migration; sau dbt parity/cutover, deprecate standalone Python `--stage gold` và cập nhật CLI/help/README. Đường chạy Gold riêng được hỗ trợ trong kiến trúc mục tiêu là dbt.
3. **Failure attribution — WS5-07:** full pipeline có thể ghi Bronze gate failure thành `failed_stage=silver`. Sửa và thêm test để report/log chỉ đúng stage thực sự thất bại, giúp Airflow alert và người vận hành định vị đúng bước.

## 7. Windows và Airflow — ghi chú hoãn triển khai

- Tiếp tục phát triển và review source trên Windows như hiện tại.
- Chưa cài hoặc cấu hình Linux VM trong phạm vi hiện tại.
- Airflow không có runtime native Windows được hỗ trợ chính thức như ứng dụng Python thông thường. Trước khi chạy scheduler thật, cần chọn môi trường chạy, ví dụ Linux containers qua Docker Desktop/WSL2 hoặc một dịch vụ Airflow bên ngoài.
- Đây là quyết định hoãn, không phải yêu cầu cài Linux ngay để bắt đầu thiết kế dbt hoặc DAG.
- Khi chọn runtime, kiểm tra lại đường mạng tới SQL Server/PostgreSQL và phương án xác thực. Windows Authentication mặc định có thể cần cấu hình khác khi ETL chạy trong Linux container.

## 8. Ước lượng sơ bộ

Ước lượng cho một người vừa triển khai vừa học, chưa bao gồm thời gian xử lý sự cố network/authentication:

- Chốt contract và mapping: 1–3 ngày.
- dbt project và migration/test Silver: 1–2 tuần.
- Gold dbt, tests, candidate publication và rerun riêng: 1–2 tuần.
- DAG Airflow, truyền metadata và kiểm thử: 3–7 ngày.
- Reliability, CI, parity và cutover: 1–2 tuần.

**Tổng sơ bộ:** khoảng 4–7 tuần làm việc. Đây là estimate ban đầu; snapshot contract và cách bảo toàn atomic publication là hai phần có thể làm thay đổi đáng kể effort.

## 9. Các quyết định cần chốt trước khi tạo implementation tickets

- **Đã chốt load mode:** full refresh trong phase này; incremental extraction được hoãn sang future scope.
- **Đã chốt cho phase này:** DAG chạy bằng manual trigger; tần suất/giờ và timezone sẽ được chốt trước khi bật schedule trong môi trường vận hành.
- **Đã chốt rejected-row policy:** strict-zero; bất kỳ rejected row nào chặn publish/downstream.
- Recovery đọc persistent manifest và Airflow DAG-level acquire/release/renew của lease còn cần hoàn tất; historical Bronze backfill đã được hoãn khỏi phase này.
- Naming/version convention, promoter contract và retention/cleanup cho custom dbt materialization; nguyên tắc candidate + promote nguyên tử đã được chốt.
- Python Gold được giữ làm baseline qua full legacy pipeline trong migration; standalone Python `--stage gold` deprecate sau dbt parity/cutover.
- Môi trường thực thi Airflow sau này; hiện tại vẫn hoãn cài đặt runtime trên Windows.

