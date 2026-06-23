# BÀI 2: Tối ưu Prompt

## Kỹ thuật Multiple Options, Trade-offs và Phân tích Giả định

## Prompt sau khi tối ưu

```text
Bạn là một Solution Architect chuyên thiết kế hệ thống backend Spring Boot có khả năng chịu tải lớn.

Bối cảnh:
Tôi đang xây dựng Notification Service để gửi thông báo khuyến mãi qua Email và SMS cho khoảng 1 triệu người dùng. Nếu gửi đồng bộ trong lúc người dùng thao tác API, hệ thống có thể bị timeout và nghẽn tài nguyên.

Mục tiêu:
Hãy tư vấn kiến trúc xử lý bất đồng bộ phù hợp, không viết code ngay từ đầu.

Yêu cầu:
1. Đề xuất ít nhất 3 phương án triển khai, ví dụ:
   - Spring Boot @Async
   - Message Queue như RabbitMQ
   - Kafka hoặc hệ thống Event Streaming
2. Lập bảng so sánh các phương án theo các tiêu chí:
   - Ưu điểm
   - Nhược điểm
   - Độ phức tạp triển khai
   - Khả năng mở rộng
   - Khả năng retry khi gửi thất bại
   - Tình huống phù hợp
3. Phân tích What-if Scenario:
   - Nếu có 1 triệu thông báo cần gửi trong 5 phút thì điều gì xảy ra?
   - Nếu Email/SMS Provider bị chậm hoặc timeout thì hệ thống nên xử lý thế nào?
   - Nếu cần tránh gửi trùng thông báo thì nên thiết kế ra sao?
4. Đưa ra khuyến nghị phương án phù hợp nhất cho hệ thống thực tế và giải thích lý do.
5. Nếu cần, chỉ cung cấp đoạn code Java minh họa ngắn cho phương án được khuyến nghị.

Định dạng đầu ra:
- Bảng so sánh kiến trúc.
- Phân tích What-if Scenario.
- Kết luận lựa chọn giải pháp.
- Code minh họa ngắn nếu cần.
```

## Phản hồi AI sau khi chạy thử Prompt

````markdown
## 1. Bảng so sánh các phương án kiến trúc

| Phương án | Ưu điểm | Nhược điểm | Độ phức tạp | Khả năng mở rộng | Retry | Phù hợp khi |
|---|---|---|---|---|---|---|
| Spring Boot `@Async` | Dễ triển khai, không cần thêm hạ tầng phức tạp | Phụ thuộc tài nguyên của chính ứng dụng API, dễ nghẽn thread pool khi tải lớn | Thấp | Thấp đến trung bình | Khó kiểm soát nếu không tự xây cơ chế retry | Dự án nhỏ, số lượng thông báo ít |
| RabbitMQ | Tách API khỏi xử lý gửi thông báo, hỗ trợ queue, retry, dead-letter queue | Cần vận hành thêm message broker | Trung bình | Cao | Tốt | Hệ thống cần xử lý bất đồng bộ ổn định |
| Kafka | Throughput rất cao, phù hợp dữ liệu lớn, hỗ trợ consumer group | Cấu hình và vận hành phức tạp hơn RabbitMQ | Cao | Rất cao | Cần thiết kế retry topic hoặc dead-letter topic | Hệ thống quy mô lớn, cần xử lý hàng triệu event |

## 2. Phân tích What-if Scenario

### Trường hợp 1: Có 1 triệu thông báo trong 5 phút

Nếu dùng `@Async`, ứng dụng API có thể bị quá tải vì phải vừa xử lý request người dùng vừa gửi thông báo. Thread pool có thể đầy, dẫn đến timeout hoặc làm chậm toàn bộ hệ thống.

Nếu dùng RabbitMQ hoặc Kafka, API chỉ cần ghi message vào queue/topic. Worker hoặc consumer sẽ xử lý dần ở phía sau. Khi tải tăng, có thể scale thêm worker/consumer để tăng tốc độ xử lý.

### Trường hợp 2: Email/SMS Provider bị chậm hoặc timeout

Nếu provider bị chậm, hệ thống không nên giữ request người dùng chờ kết quả gửi thông báo. Message nên được retry theo cơ chế nền.

Với RabbitMQ có thể dùng retry queue và dead-letter queue. Với Kafka có thể dùng retry topic và dead-letter topic. Nếu gửi thất bại nhiều lần, message được đưa vào vùng lỗi để xử lý thủ công hoặc chạy lại sau.

### Trường hợp 3: Cần tránh gửi trùng thông báo

Nên thiết kế `notificationId` duy nhất cho mỗi thông báo. Worker cần kiểm tra idempotency key trước khi gửi. Nếu thông báo đã được gửi thành công trước đó thì không gửi lại lần nữa.

## 3. Khuyến nghị giải pháp

Với hệ thống gửi Email và SMS cho 1 triệu người dùng, phương án phù hợp nhất là sử dụng **Message Queue hoặc Kafka kết hợp Worker Service**.

Nếu hệ thống mới triển khai và muốn cân bằng giữa độ phức tạp và độ ổn định, có thể chọn RabbitMQ. Nếu hệ thống có quy mô rất lớn và cần throughput cao, Kafka là lựa chọn tốt hơn.

## 4. Code Java minh họa với RabbitMQ

```java
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class NotificationProducer {

    private final RabbitTemplate rabbitTemplate;

    public void publishPromotionNotification(NotificationMessage message) {
        rabbitTemplate.convertAndSend(
                "notification.exchange",
                "promotion.routing-key",
                message
        );
    }
}
```

```java
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
public class NotificationConsumer {

    @RabbitListener(queues = "promotion.notification.queue")
    public void consume(NotificationMessage message) {
        // 1. Kiểm tra notificationId để tránh gửi trùng
        // 2. Gửi Email hoặc SMS
        // 3. Nếu lỗi tạm thời, cho phép retry
        // 4. Nếu lỗi nhiều lần, chuyển sang dead-letter queue
        System.out.println("Sending notification: " + message.getNotificationId());
    }
}
```
````

## Kết luận ngắn

Prompt tối ưu trên tốt hơn prompt thô vì không ép AI viết code ngay. Thay vào đó, nó buộc AI phân tích nhiều lựa chọn, so sánh trade-offs và kiểm tra các tình huống tải cao trước khi đề xuất giải pháp.
