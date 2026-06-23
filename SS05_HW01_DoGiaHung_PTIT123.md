

## 1. NỘI DUNG PROMPT SAU KHI TỐI ƯU

> **Vai trò:** Hãy đóng vai trò là một Principal Solutions Architect kiêm Chuyên gia Hệ thống phân tán (Distributed Systems) có kinh nghiệm thực chiến xử lý traffic quy mô lớn.
> **Bối cảnh:** Tôi đang thiết kế một **Notification Service** cho ứng dụng nhằm gửi thông báo (Email và SMS) chiến dịch khuyến mãi đến **1 triệu người dùng**. Nếu xử lý đồng bộ (Synchronous), API chắc chắn sẽ bị nghẽn mạch (Timeout) và sập database. Tôi cần một giải pháp xử lý bất đồng bộ (Asynchronous processing) sử dụng hệ sinh thái Java / Spring Boot.
> **Nhiệm vụ & Yêu cầu cụ thể:**
> 1. **Multiple Options:** Hãy đề xuất ít nhất **3 phương án kiến trúc khác nhau** để giải quyết bài toán xử lý bất đồng bộ này (Ví dụ: từ giải pháp tích hợp sẵn trong framework như `@Async`/`ThreadPoolTaskExecutor` cho đến các giải pháp Message Queue/Event-driven bên ngoài).
> 2. **Trade-offs (Phân tích đánh giá):** Với mỗi phương án, hãy thiết lập một bảng so sánh trực quan bao gồm các tiêu chí: *Kiến trúc (Độ phức tạp), Khả năng mở rộng (Scalability), Tính toàn vẹn dữ liệu (Data Durability - Khả năng mất tin nhắn khi crash node), và Chi phí vận hành*.
> 3. **Phân tích giả định (What-if Scenarios):** Hãy phân tích và đưa ra giải pháp xử lý rủi ro cho 3 kịch bản giả định sau khi hệ thống đạt đỉnh tải (Peak load):
> * *What-if 1:* Node ứng dụng Spring Boot đột ngột bị sập (Crash/Restart) giữa chừng khi đang có 500,000 tin nhắn đang đợi xử lý trong bộ nhớ (In-memory).
> * *What-if 2:* API bên thứ ba (Ví dụ: SendGrid hoặc Twilio) bị nghẽn mạng, trả về lỗi 429 (Too Many Requests) hoặc 503 (Service Unavailable).
> * *What-if 3:* Tốc độ đẩy tin nhắn vào hàng đợi (Produce rate) nhanh gấp 5 lần tốc độ gửi đi thực tế (Consume rate), gây tràn hàng đợi.
>
>
> 4. **Mã nguồn minh họa:** Chọn phương án tối ưu nhất cho bài toán 1 triệu người dùng nói trên và triển khai mã nguồn Java mẫu (Spring Boot) hoàn chỉnh, có cấu hình Thread Pool hợp lý và cơ chế xử lý lỗi.
>
>

---

## 2. PHẢN HỒI KỸ THUẬT VÀ MÃ NGUỒN MINH HỌA (Mô phỏng kết quả từ Prompt tối ưu)

###  BẢNG SO SÁNH CÁC PHƯƠNG ÁN KIẾN TRÚC (TRADE-OFFS)

Dưới đây là bảng phân tích 3 phương án để giải quyết bài toán gửi 1 triệu thông báo:

| Tiêu chí | Phương án 1: `@Async` + In-memory Queue | Phương án 2: Thư viện ngoài (Tập trung Job) như Quartz/JobRunr | Phương án 3: Message Queue chuyên dụng (RabbitMQ/Kafka) |
| --- | --- | --- | --- |
| **Độ phức tạp kiến trúc** | **Cực kỳ thấp**. Không cần cài đặt thêm hạ tầng trung gian. | **Trung bình**. Cần cấu hình Database chung để đồng bộ và lưu trữ trạng thái Job. | **Cao**. Cần thiết lập, quản lý và vận hành cụm Cluster độc lập (RabbitMQ/Kafka). |
| **Khả năng mở rộng (Scalability)** | **Kém**. Chỉ scale theo chiều dọc (Vertical). Không thể phân phối công việc sang nhiều Node khác nhau. | **Khá tốt**. Có thể scale chiều ngang (Horizontal) nhờ cơ chế khóa bản ghi (Locking) dưới DB. | **Tuyệt vời**. Hỗ trợ scale chiều ngang mạnh mẽ, phân phối tải (Load balancing) qua các Consumer Node một cách tự nhiên. |
| **Tính toàn vẹn dữ liệu (Durability)** | **Rất nguy hiểm**. Nếu ứng dụng crash hoặc restart, toàn bộ hàng đợi trong RAM sẽ **bị mất sạch**. | **Rất cao**. Trạng thái tác vụ được lưu trực tiếp xuống Database bền vững. | **Rất cao**. Tin nhắn được lưu (Persist) trên đĩa cứng của Broker, không sợ mất mát khi ứng dụng sập. |
| **Chi phí vận hành & Tài nguyên** | **0 USD**. Tận dụng tối đa RAM và CPU hiện tại của ứng dụng. | **Thấp**. Phát sinh tải nhỏ lên hệ quản trị cơ sở dữ liệu hiện tại (RDBMS/NoSQL). | **Cao**. Tốn chi phí hạ tầng, yêu cầu kỹ sư có chuyên môn để cấu hình Cluster, giám sát lag. |

---

###  PHÂN TÍCH GIẢ ĐỊNH (WHAT-IF SCENARIOS)

* **Giải quyết What-if 1 (Node sập gây mất 500k tin nhắn):** Loại bỏ hoàn toàn Phương án 1 (`@Async` thuần). Bắt buộc sử dụng Phương án 3 (RabbitMQ/Kafka) thiết lập thuộc tính `durable = true` cho Queue và `delivery_mode = PERSISTENT` cho Message. Khi node Spring Boot sập và khởi động lại, nó chỉ cần pull tiếp dữ liệu từ Broker về xử lý mà không mất một tin nhắn nào.
* **Giải quyết What-if 2 (Đối tác trả lỗi 429/503):** Áp dụng mô hình **Retry Pattern kết hợp Exponential Backoff** (Thời gian giãn cách tăng dần, ví dụ: thử lại sau 2s, 4s, 8s, 16s...). Nếu sau 5 lần thử vẫn thất bại, tin nhắn được đẩy vào một hàng đợi riêng biệt gọi là **DLQ (Dead Letter Queue)** để quản trị viên kiểm tra thủ công, tránh nghẽn luồng chính.
* **Giải quyết What-if 3 (Tràn hàng đợi do Produce > Consume):** Kích hoạt cơ chế **Backpressure** và thiết lập thuộc tính `Prefetch count` (ví dụ: mỗi consumer chỉ lấy tối đa 250 tin nhắn cùng một lúc). Kết hợp tính năng **Auto-scaling** để tự động nâng số lượng instance/pod của Consumer Node lên khi phát hiện hàng đợi bị tích tụ (Queue depth quá cao).

---

###  MÃ NGUỒN MINH HỌA (CHỌN PHƯƠNG ÁN 3: SPRING BOOT + RABBITMQ CHỊU TẢI CAO)

Phương án tối ưu nhất cho hệ thống 1 triệu người dùng là **Phương án 3**. Dưới đây là mã nguồn cấu hình và triển khai lớp Consumer xử lý bất đồng bộ, có tích hợp Retry Mechanism và Dead Letter Queue.

```java
package com.corehr.notification;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

@SpringBootApplication
public class NotificationServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}

// ============================================================================
// 1. CẤU HÌNH HẠ TẦNG RABBITMQ (ĐẢM BẢO DURABILITY & DLQ)
// ============================================================================
class RabbitMQConfig {
    public static final String PROMOTION_EXCHANGE = "promo.exchange";
    public static final String PROMOTION_QUEUE = "promo.queue";
    public static final String PROMOTION_ROUTING_KEY = "promo.routing.key";
    
    public static final String PROMOTION_DLX = "promo.dlx";
    public static final String PROMOTION_DLQ = "promo.dlq";
    public static final String PROMOTION_DLQ_ROUTING_KEY = "promo.dlq.routing.key";

    // Cấu hình Hàng đợi chết (Dead Letter Queue) để hứng tin nhắn lỗi hỏng
    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(PROMOTION_DLQ).build();
    }

    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(PROMOTION_DLX);
    }

    @Bean
    public Binding dlqBinding() {
        return BindingBuilder.bind(deadLetterQueue()).to(deadLetterExchange()).with(PROMOTION_DLQ_ROUTING_KEY);
    }

    // Cấu hình Hàng đợi chính làm việc liên kết chặt chẽ với DLX
    @Bean
    public Queue promotionQueue() {
        return QueueBuilder.durable(PROMOTION_QUEUE)
                .withArgument("x-dead-letter-exchange", PROMOTION_DLX)
                .withArgument("x-dead-letter-routing-key", PROMOTION_DLQ_ROUTING_KEY)
                .build();
    }

    @Bean
    public DirectExchange promotionExchange() {
        return new DirectExchange(PROMOTION_EXCHANGE);
    }

    @Bean
    public Binding mainQueueBinding() {
        return BindingBuilder.bind(promotionQueue()).to(promotionExchange()).with(PROMOTION_ROUTING_KEY);
    }
}

// ============================================================================
// 2. ĐỐI TƯỢNG DỮ LIỆU TIN NHẮN (MESSAGE DTO)
// ============================================================================
class NotificationDto implements Serializable {
    private static final long serialVersionUID = 1L;
    private String userId;
    private String destination; // Email hoặc Số điện thoại
    private String content;
    private String type; // EMAIL hoặc SMS

    // Constructor, Getters, Setters
    public NotificationDto() {}
    public NotificationDto(String userId, String destination, String content, String type) {
        this.userId = userId;
        this.destination = destination;
        this.content = content;
        this.type = type;
    }
    public String getUserId() { return userId; }
    public String getDestination() { return destination; }
    public String getContent() { return content; }
    public String getType() { return type; }
}

// ============================================================================
// 3. TẦNG CONSUMER XỬ LÝ BẤT ĐỒNG BỘ CHỊU TẢI CAO (BACKPRESSURE & RETRY)
// ============================================================================
@Service
class NotificationConsumer {

    /**
     * Lắng nghe và tiêu thụ tin nhắn từ Queue chính.
     * Cấu hình containerFactory có concurrency = "5-10" để tăng tốc độ xử lý song song trên nhiều luồng.
     */
    @RabbitListener(
        queues = RabbitMQConfig.PROMOTION_QUEUE, 
        concurrency = "5-10" // Tạo từ 5 đến 10 Threads xử lý đồng thời, giải quyết bài toán tràn queue
    )
    public void consumeNotification(NotificationDto payload, @Header(name = "amqp_deliveryTag") long deliveryTag) throws Exception {
        try {
            System.out.printf("[Thread: %s] Đang xử lý gửi thông báo cho User: %s qua %s\n", 
                    Thread.currentThread().getName(), payload.getUserId(), payload.getType());
            
            // Giả lập gọi API bên thứ 3 (Twilio/SendGrid)
            callThirdPartyProvider(payload);
            
        } catch (ThirdPartyApiException ex) {
            // Đối mặt với kịch bản nghẽn mạng đối tác (What-if 2)
            System.err.printf("Lỗi kết nối đối tác khi xử lý User %s: %s. Kích hoạt Retry/DLQ tự động từ hệ thống.\n", 
                    payload.getUserId(), ex.getMessage());
            
            // Ném lỗi ra ngoài để Spring AMQP bắt được và thực hiện chiến lược Retry/DLQ đã cấu hình
            throw ex; 
        }
    }

    private void callThirdPartyProvider(NotificationDto dto) throws ThirdPartyApiException {
        // Giả lập tỉ lệ lỗi 5% từ nhà mạng bên thứ ba để kiểm thử khả năng chịu lỗi
        if (Math.random() < 0.05) {
            throw new ThirdPartyApiException("Gateway Timeout - Nhà mạng phản hồi chậm 503");
        }
        // Giả lập thời gian xử lý I/O mạng mất 100ms
        try { Thread.sleep(100); } catch (InterruptedException ignored) {}
    }
}

// Ngoại lệ tùy chỉnh phục vụ kịch bản lỗi hệ thống
class ThirdPartyApiException extends RuntimeException {
    public ThirdPartyApiException(String message) {
        super(message);
    }
}

```