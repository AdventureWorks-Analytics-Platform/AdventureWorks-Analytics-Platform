# Tổng quan dự án AdventureWorks

Cập nhật 23/12/2026.

## Tổng quan

Dự án gom dữ liệu của AdventureWorks về một chỗ, kiểm tra cho đúng rồi đưa lên báo cáo, tự chạy lúc 09:00 mỗi sáng. AdventureWorks là công ty xe đạp mẫu của Microsoft, nên mọi con số dưới đây là dữ liệu minh họa.

**Hiện trạng:** ba tính năng mới đã xong và có trên báo cáo từ 23/12/2026. Báo cáo giờ phủ đủ bốn mảng đặt ra từ đầu: bán hàng, khách hàng, sản xuất và tồn kho, mua hàng. Còn hai việc nhỏ: làm trang tra cứu ý nghĩa các bảng dữ liệu, và cập nhật phần giới thiệu dự án.

## Điểm chính

| Tính năng mới | Câu hỏi trả lời được | Số liệu cho thấy |
|---|---|---|
| Bán hàng theo loại hàng và kênh bán | Loại hàng nào, kênh nào mang về nhiều tiền nhất? | Xe đạp chiếm 86% doanh thu. Đại lý mang về 73%, bán online 27%. |
| Mua hàng | Mua của ai nhiều nhất, hàng của ai hay bị trả? | Đã mua 63,8 triệu đô la từ 86 nhà cung cấp. Năm nhà lớn nhất chiếm 24,6%. Cứ 100 món nhận về thì khoảng 3 món bị trả. |
| Khách hàng quay lại | Khách mua lần đầu rồi có quay lại không? | Ở tháng thứ 3 sau đơn đầu tiên, 79,4% cửa hàng có mua lại, còn khách cá nhân chỉ 2,4%. |

Cửa hàng thường mua theo quý, nên tháng thứ nhất gần như không ai quay lại là bình thường. Khách cá nhân quay lại chậm hơn nhiều: tới tháng thứ 12 mới đạt 7,7%.

## Luồng làm việc

Chỉ số liệu đã kiểm tra khớp mới lên báo cáo. Ô tô màu là phần mới hoặc có thêm nội dung trong đợt này.

```mermaid
flowchart TD
    A1["Bán hàng<br/>thêm loại hàng"]:::moi --> B1
    A2["Khách hàng"] --> B1
    A3["Sản xuất, tồn kho"] --> B1
    A4["Mua hàng<br/>mảng mới"]:::moi --> B1
    B1["Bước 1: Gom về một chỗ<br/>chép nguyên bản gốc"] --> B2["Bước 2: Làm sạch<br/>bỏ dòng trùng, chuẩn hóa"]
    B2 --> B3["Bước 3: Xếp thành bảng báo cáo<br/>làm ở bản nháp riêng"]
    B3 --> C{"Bước 4: Kiểm tra<br/>số có khớp không?"}
    C -->|Không khớp| D["Giữ báo cáo cũ, chạy lại bước bị lỗi<br/>vẫn lỗi thì gửi email"]
    C -->|Khớp| E["Báo cáo Power BI, 5 trang"]
    E --> E1["Bán hàng"]
    E --> E2["Loại hàng và kênh bán"]:::moi
    E --> E3["Khách hàng<br/>thêm 2 biểu đồ"]:::moi
    E --> E4["Tồn kho và sản xuất"]
    E --> E5["Mua hàng"]:::moi
    classDef moi fill:#dbe8fb,stroke:#2a6fdb,color:#111111
```

Bước 1, 2 và 3 có tên kỹ thuật là Bronze, Silver và Gold. dbt là công cụ làm bước 2 và 3, Airflow là công cụ hẹn giờ chạy.

## Trước và sau khi release

Release là lúc tính năng được đưa vào dùng thật.

| Phần | Trước | Sau |
|---|---|---|
| Bán hàng | Chưa tách được theo loại hàng và kênh bán | Có trang riêng, bấm từ loại hàng xuống nhóm hàng nhỏ hơn |
| Mua hàng | Chưa có dữ liệu | 4.012 đơn mua, có trang riêng |
| Khách hàng | Chỉ xếp hạng khách theo mức mua | Thêm khách mới, khách quay lại và tỷ lệ quay lại theo tháng |
| Biểu đồ 10 sản phẩm bán chạy | Chọn nhầm theo tên sản phẩm | Chọn đúng theo doanh thu |
| Thời gian chạy mỗi lượt | Gần 10 phút | Khoảng 2 đến 4 phút |
| Khi có lỗi | Phải chạy lại từ đầu, không ai báo | Chỉ chạy lại bước lỗi, và có email báo |

## Những gì bị ảnh hưởng

- **Báo cáo Power BI** (phần mềm xem báo cáo): thêm hai trang và hai biểu đồ ở trang Customers. Các trang cũ giữ nguyên, trừ biểu đồ 10 sản phẩm bán chạy đã sửa.
- **Bộ lọc ngày ở trang bán hàng:** có thêm tháng 4/2011 và tháng 7 đến 10/2014. Các tháng này trống vì chỉ có dữ liệu mua hàng.
- **Máy tính lúc 09:00:** bộ nhớ còn trống rất ít khi chạy, nên tránh mở Power BI vào lúc đó.
- **Không bị ảnh hưởng:** tổng doanh thu vẫn là 109.846.381,42 đô la, và dữ liệu gốc của công ty chỉ được đọc, không bị sửa.

## Kết quả kiểm tra

Cả ba tính năng đều đạt khi thử trên dữ liệu thật, trước khi đưa lên báo cáo.

- **Bán hàng:** cộng các loại hàng lại, hoặc cộng hai kênh lại, đều ra đúng tổng doanh thu.
- **Mua hàng:** số đơn, số lượng và tổng tiền trên báo cáo khớp với dữ liệu gốc đã làm sạch.
- **Khách hàng:** tổng doanh thu của các nhóm khách khớp với tổng doanh thu bán hàng.
- **Khi có sự cố:** thử làm hỏng bước cuối, hệ thống chỉ chạy lại bước đó và mất 13 giây.

**Còn chờ xác nhận:** cách chạy mới theo từng bước đã đạt khi chạy thử trên kho dữ liệu thật. Lượt tự động đầu tiên là 09:00 ngày 24/12/2026.

## Giá trị mang lại

Hai trong ba mục tiêu đạt trọn vẹn. Mục tiêu về mua hàng đạt một phần, vì dữ liệu gốc không ghi ngày nhận hàng.

| Mục tiêu ban đầu | Kết quả | Giúp quyết định việc gì |
|---|---|---|
| Biết loại hàng và kênh nào bán tốt | Đạt | Ưu tiên hàng và kênh nào khi lên kế hoạch bán |
| Biết nhà cung cấp nào rẻ, nào giao đúng hẹn | Một phần: xem được số tiền mua và tỷ lệ hàng bị trả của từng nhà | Nên xem lại nhà cung cấp nào, có đang phụ thuộc vào vài nhà không |
| Biết khách có quay lại không | Đạt | Chăm lại khách cá nhân, và liên hệ cửa hàng theo nhịp mua hằng quý |

**Chưa đo được:**

- Giá trị bằng tiền hoặc số giờ tiết kiệm, vì đây là dữ liệu mẫu và chưa có người dùng thật.
- Nhà cung cấp nào giao đúng hẹn, và ai bán rẻ hơn cho cùng một món hàng.
- Thay đổi theo từng ngày, vì đơn bán trong dữ liệu mẫu dừng ở tháng 6/2014. Mỗi sáng báo cáo ra cùng một kết quả.
