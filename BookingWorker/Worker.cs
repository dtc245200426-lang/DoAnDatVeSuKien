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
        // ========================================
        // BÀI 8 - ĐỌC CẤU HÌNH MÔI TRƯỜNG
        // ========================================

        var rabbitHost =
            _configuration["RabbitMq:HostName"]
            ?? "localhost";

        var rabbitUser =
            _configuration["RabbitMq:UserName"]
            ?? "guest";

        var rabbitPassword =
            _configuration["RabbitMq:Password"]
            ?? "guest";

        // Thời gian xử lý đơn đặt vé
        var delaySeconds = Math.Clamp(
            _configuration.GetValue(
                "Worker:DelaySeconds", 2),
            0,
            60);

        _logger.LogInformation(
            "[BAI 8] RabbitMQ Host: {Host}",
            rabbitHost);

        _logger.LogInformation(
            "[BAI 8] Worker Delay: {Delay} giay",
            delaySeconds);

        // ========================================
        // KẾT NỐI RABBITMQ
        // ========================================

        var factory = new ConnectionFactory
        {
            HostName = rabbitHost,
            UserName = rabbitUser,
            Password = rabbitPassword,

            // Tự động phục hồi kết nối
            AutomaticRecoveryEnabled = true,

            NetworkRecoveryInterval =
                TimeSpan.FromSeconds(10),

            // Timeout kết nối
            RequestedConnectionTimeout =
                TimeSpan.FromSeconds(5)
        };

        await using var connection =
            await factory.CreateConnectionAsync(
                stoppingToken);

        _logger.LogInformation(
            "[BAI 8] Ket noi RabbitMQ thanh cong.");

        // ========================================
        // BÀI 6 - CHANNEL NHẬN YÊU CẦU ĐẶT VÉ
        // ========================================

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

        // ========================================
        // BÀI 7 - EVENT PUBLISHER
        // ========================================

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
            "[BAI 7] Topic Exchange: {Exchange}",
            Topics.Exchange);

        // ========================================
        // BÀI 6 - COMPETING CONSUMERS
        // ========================================

        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false,
            cancellationToken: stoppingToken);

        // Khởi tạo Consumer
        var consumer =
            new AsyncEventingBasicConsumer(channel);

        // ========================================
        // BÀI 8 - XỬ LÝ LỖI VÀ THỬ LẠI
        // ========================================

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
                    "[BAI 8] Xu ly loi. Thu lai sau 5 giay.");

                await Task.Delay(
                    TimeSpan.FromSeconds(5),
                    stoppingToken);

                // Đưa message trở lại hàng đợi
                await channel.BasicNackAsync(
                    args.DeliveryTag,
                    multiple: false,
                    requeue: true,
                    cancellationToken: stoppingToken);
            }
        };

        // ========================================
        // HÀM XỬ LÝ ĐƠN ĐẶT VÉ
        // ========================================

        async Task ProcessAsync(
            BasicDeliverEventArgs eventArgs)
        {
            BookingMessage? payload;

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

            // Loại bỏ thông điệp không hợp lệ
            if (payload is null || payload.BookingId <= 0)
            {
                _logger.LogWarning(
                    "[NACK] Thong diep JSON khong hop le.");

                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: false,
                    cancellationToken: stoppingToken);

                return;
            }

            // ====================================
            // BÀI 8 - STRUCTURED LOGGING
            // ====================================

            _logger.LogInformation(
                "[PID {Pid}] Nhan don #{BookingId} | " +
                "Redelivered={Redelivered}",
                Environment.ProcessId,
                payload.BookingId,
                eventArgs.Redelivered);

            // Thời gian xử lý lấy từ cấu hình
            await Task.Delay(
                TimeSpan.FromSeconds(delaySeconds),
                stoppingToken);

            // ====================================
            // KẾT NỐI CƠ SỞ DỮ LIỆU
            // ====================================

            using var scope =
                _scopeFactory.CreateScope();

            var db = scope.ServiceProvider
                .GetRequiredService<AppDbContext>();

            // Giao dịch bảo vệ số lượng vé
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

                // =================================
                // BÀI 7 - IDEMPOTENCY
                // =================================

                // Không trừ vé lại khi xử lý trùng đơn
                if (booking.Status != "Pending")
                {
                    messageText =
                        $"Trạng thái đã lưu: {booking.Status}";

                    _logger.LogInformation(
                        "[IDEMPOTENCY] Don #{Id} da xu ly. " +
                        "Khong tru ve lan nua.",
                        booking.Id);
                }
                else if (ev is not null &&
                         ev.AvailableTickets >= booking.Quantity)
                {
                    // Xác nhận đặt vé
                    ev.AvailableTickets -= booking.Quantity;

                    booking.Status = "Confirmed";

                    messageText =
                        $"Đặt vé thành công " +
                        $"({booking.Quantity} vé). " +
                        $"Sự kiện còn lại " +
                        $"{ev.AvailableTickets} vé.";

                    _logger.LogInformation(
                        "[CONFIRMED] PID={Pid} | " +
                        "BookingId={BookingId} | " +
                        "Quantity={Quantity} | " +
                        "Remaining={Remaining}",
                        Environment.ProcessId,
                        booking.Id,
                        booking.Quantity,
                        ev.AvailableTickets);
                }
                else
                {
                    // Từ chối đơn đặt vé
                    booking.Status = "Rejected";

                    messageText =
                        "Rất tiếc, không đủ số lượng vé còn lại.";

                    _logger.LogWarning(
                        "[REJECTED] Don #{BookingId} " +
                        "khong du ve.",
                        booking.Id);
                }

                // =================================
                // LƯU KẾT QUẢ SQL SERVER
                // =================================

                await db.SaveChangesAsync(stoppingToken);

                await transaction.CommitAsync(
                    stoppingToken);

                _logger.LogInformation(
                    "[DATABASE] Da luu don #{BookingId}",
                    booking.Id);

                // =================================
                // BÀI 7 - TẠO EVENT CONTRACT
                // =================================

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
                    JsonSerializer.SerializeToUtf8Bytes(
                        result);

                // Cấu hình thuộc tính message
                var properties = new BasicProperties
                {
                    Persistent = true,

                    MessageId = result.MessageId,

                    ContentType = "application/json"
                };

                // =================================
                // BÀI 8 - TIMEOUT KHI PUBLISH
                // =================================

                using var publishTimeout =
                    CancellationTokenSource
                        .CreateLinkedTokenSource(
                            stoppingToken);

                publishTimeout.CancelAfter(
                    TimeSpan.FromSeconds(5));

                // =================================
                // BÀI 7 - PHÁT SỰ KIỆN
                // =================================

                await publisher.BasicPublishAsync(
                    exchange: Topics.Exchange,

                    routingKey: result.RoutingKey,

                    mandatory: true,

                    basicProperties: properties,

                    body: body,

                    cancellationToken:
                        publishTimeout.Token);

                _logger.LogInformation(
                    "[PUBLISHER] MessageId={MessageId} | " +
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

            // ====================================
            // BÀI 6 - MANUAL ACK
            // ====================================

            await channel.BasicAckAsync(
                eventArgs.DeliveryTag,
                multiple: false,
                cancellationToken: stoppingToken);

            _logger.LogInformation(
                "[ACK] Hoan thanh don #{BookingId}",
                payload.BookingId);
        }

        // ========================================
        // ĐĂNG KÝ CONSUMER
        // ========================================

        await channel.BasicConsumeAsync(
            queue: "booking_queue",
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        _logger.LogInformation(
            "[BAI 8] BookingWorker PID={Pid} " +
            "dang lang nghe booking_queue...",
            Environment.ProcessId);

        // ========================================
        // BÀI 8 - GRACEFUL SHUTDOWN
        // ========================================

        try
        {
            await Task.Delay(
                Timeout.InfiniteTimeSpan,
                stoppingToken);
        }
        catch (OperationCanceledException)
            when (stoppingToken.IsCancellationRequested)
        {
            _logger.LogInformation(
                "[BAI 8] BookingWorker nhan tin hieu dung.");
        }
    }

    // Cấu trúc message nhận từ TicketAPI
    private record BookingMessage(int BookingId);
}