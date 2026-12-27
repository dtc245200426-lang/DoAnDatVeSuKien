using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace BookingWorker;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConfiguration _configuration;

    public Worker(
        ILogger<Worker> logger,
        IServiceScopeFactory scopeFactory,
        IConfiguration configuration)
    {
        _logger = logger;
        _scopeFactory = scopeFactory;
        _configuration = configuration;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        // Kết nối RabbitMQ
        var rabbitHost =
            Environment.GetEnvironmentVariable("RabbitMq__HostName")
            ?? _configuration["RabbitMq:HostName"]
            ?? "localhost";

        var factory = new ConnectionFactory
        {
            HostName = rabbitHost,
            AutomaticRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(10)
        };

        await using var connection =
            await factory.CreateConnectionAsync(stoppingToken);

        // Channel nhận yêu cầu đặt vé - Bài 6
        await using var channel =
            await connection.CreateChannelAsync(
                cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: "booking_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        // ==========================================
        // BÀI 7.2 - EVENT PUBLISHER
        // ==========================================

        // Tạo channel riêng để phát sự kiện
        // Bật Publisher Confirms
        await using var publisher =
            await connection.CreateChannelAsync(
                new CreateChannelOptions(true, true),
                stoppingToken);

        // Khai báo Topic Exchange
        await publisher.ExchangeDeclareAsync(
            exchange: Topics.Exchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            cancellationToken: stoppingToken);

        _logger.LogInformation(
            "[BAI 7] Da khai bao Topic Exchange: {Exchange}",
            Topics.Exchange);

        // Bài 6 - Competing Consumers
        // Mỗi Worker chỉ giữ tối đa 1 message chưa ACK
        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, args) =>
        {
            try
            {
                await ProcessAsync(args);
            }
            catch (Exception ex)
                when (!stoppingToken.IsCancellationRequested)
            {
                _logger.LogError(
                    ex,
                    "Xu ly don hang loi. Thu lai sau 5 giay.");

                await Task.Delay(5000, stoppingToken);

                await channel.BasicNackAsync(
                    args.DeliveryTag,
                    multiple: false,
                    requeue: true,
                    cancellationToken: stoppingToken);
            }
        };

        async Task ProcessAsync(BasicDeliverEventArgs eventArgs)
        {
            BookingMessage? payload;

            // Đọc dữ liệu JSON từ RabbitMQ
            try
            {
                var json = Encoding.UTF8.GetString(
                    eventArgs.Body.Span);

                payload =
                    JsonSerializer.Deserialize<BookingMessage>(
                        json);
            }
            catch (JsonException)
            {
                payload = null;
            }

            // Loại bỏ message hỏng
            if (payload is null || payload.BookingId <= 0)
            {
                _logger.LogWarning(
                    "[PID {Pid}] JSON hong -> NACK",
                    Environment.ProcessId);

                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: false,
                    cancellationToken: stoppingToken);

                return;
            }

            _logger.LogInformation(
                "[PID {Pid}] Nhan don #{BookingId} | " +
                "redelivered={Redelivered}",
                Environment.ProcessId,
                payload.BookingId,
                eventArgs.Redelivered);

            // Mô phỏng xử lý nền trong 2 giây
            await Task.Delay(
                TimeSpan.FromSeconds(2),
                stoppingToken);

            using var scope =
                _scopeFactory.CreateScope();

            var db = scope.ServiceProvider
                .GetRequiredService<AppDbContext>();

            // Giao dịch bảo vệ cập nhật số lượng vé
            await using var transaction =
                await db.Database.BeginTransactionAsync(
                    System.Data.IsolationLevel.Serializable,
                    stoppingToken);

            var booking = await db.Bookings.FindAsync(
                [payload.BookingId],
                stoppingToken);

            if (booking is not null)
            {
                var ev = await db.Events.FindAsync(
                    [booking.EventId],
                    stoppingToken);

                string messageText;

                // Bài 7 - Idempotency
                // Không trừ vé lần nữa nếu đơn đã xử lý
                if (booking.Status != "Pending")
                {
                    messageText =
                        $"Trạng thái đã lưu: {booking.Status}";

                    _logger.LogInformation(
                        "Don #{Id} da xu ly. " +
                        "Khong tru ve lan nua.",
                        booking.Id);
                }
                else if (ev is not null &&
                         ev.AvailableTickets >= booking.Quantity)
                {
                    // Đặt vé thành công
                    ev.AvailableTickets -= booking.Quantity;

                    booking.Status = "Confirmed";

                    messageText =
                        $"Đặt vé thành công " +
                        $"({booking.Quantity} vé). " +
                        $"Sự kiện còn lại " +
                        $"{ev.AvailableTickets} vé.";

                    _logger.LogInformation(
                        "[PID {Pid}] Don #{BookingId}: " +
                        "CONFIRMED | So ve: {Qty} | " +
                        "Con lai: {Remaining}",
                        Environment.ProcessId,
                        booking.Id,
                        booking.Quantity,
                        ev.AvailableTickets);
                }
                else
                {
                    // Đặt vé thất bại
                    booking.Status = "Rejected";

                    messageText =
                        "Rất tiếc, không đủ số lượng vé còn lại.";

                    _logger.LogWarning(
                        "[PID {Pid}] Don #{BookingId}: REJECTED",
                        Environment.ProcessId,
                        booking.Id);
                }

                // Lưu kết quả vào SQL Server
                await db.SaveChangesAsync(stoppingToken);

                await transaction.CommitAsync(stoppingToken);

                // ==========================================
                // BÀI 7.2 - TẠO SỰ KIỆN KẾT QUẢ ĐẶT VÉ
                // ==========================================

                var result = new BookingResult(
                    MessageId:
                        $"booking-{booking.Id}-{booking.Status}",
                    Version: 1,
                    BookingId: booking.Id,
                    EventId: booking.EventId,
                    Status: booking.Status,
                    Message: messageText,
                    UpdatedAt: DateTime.UtcNow);

                // Chuyển sự kiện thành JSON
                var body =
                    JsonSerializer.SerializeToUtf8Bytes(result);

                // Cấu hình thuộc tính message
                var properties = new BasicProperties
                {
                    Persistent = true,
                    MessageId = result.MessageId,
                    ContentType = "application/json"
                };

                // Phát sự kiện tới Topic Exchange
                await publisher.BasicPublishAsync(
                    exchange: Topics.Exchange,
                    routingKey: result.RoutingKey,
                    mandatory: true,
                    basicProperties: properties,
                    body: body,
                    cancellationToken: stoppingToken);

                _logger.LogInformation(
                    "[BAI 7 - PUBLISHER] " +
                    "MessageId={MessageId} | " +
                    "Exchange={Exchange} | " +
                    "RoutingKey={RoutingKey} | " +
                    "Status={Status}",
                    result.MessageId,
                    Topics.Exchange,
                    result.RoutingKey,
                    result.Status);
            }
            else
            {
                _logger.LogWarning(
                    "Khong tim thay don #{BookingId}",
                    payload.BookingId);
            }

            // ACK sau khi xử lý thành công
            await channel.BasicAckAsync(
                eventArgs.DeliveryTag,
                multiple: false,
                cancellationToken: stoppingToken);

            _logger.LogInformation(
                "[ACK] Hoan thanh don #{BookingId}",
                payload.BookingId);
        }

        // Đăng ký nhận yêu cầu từ booking_queue
        await channel.BasicConsumeAsync(
            queue: "booking_queue",
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        _logger.LogInformation(
            "BookingWorker [PID {Pid}] " +
            "dang lang nghe booking_queue...",
            Environment.ProcessId);

        await Task.Delay(
            Timeout.InfiniteTimeSpan,
            stoppingToken);
    }

    private record BookingMessage(int BookingId);
}