using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

// ============================================
// BÀI 8.2 + 8.3
// NOTIFICATION API - RABBITMQ - SIGNALR
// Đề tài 03: Hệ thống đặt vé sự kiện phân tán
// ============================================

var builder = WebApplication.CreateBuilder(args);

// ============================================
// BÀI 8 - GRACEFUL SHUTDOWN
// ============================================

builder.Services.Configure<HostOptions>(options =>
{
    options.ShutdownTimeout = TimeSpan.FromSeconds(30);
});

// ============================================
// BÀI 7 - ĐĂNG KÝ SIGNALR
// ============================================

builder.Services.AddSignalR();

// Kho lưu kết quả thông báo
builder.Services.AddSingleton<NotificationStore>();

// Trạng thái kết nối RabbitMQ
builder.Services.AddSingleton<NotificationHealth>();

// Đăng ký Background Service
builder.Services.AddHostedService<NotificationWorker>();

var app = builder.Build();

// ============================================
// BÀI 8 - LOG VÒNG ĐỜI ỨNG DỤNG
// ============================================

app.Lifetime.ApplicationStarted.Register(() =>
{
    app.Logger.LogInformation(
        "[BAI 8] Booking.NotificationApi da khoi dong.");
});

app.Lifetime.ApplicationStopping.Register(() =>
{
    app.Logger.LogInformation(
        "[BAI 8] NotificationApi dang dung an toan...");
});

app.Lifetime.ApplicationStopped.Register(() =>
{
    app.Logger.LogInformation(
        "[BAI 8] NotificationApi da dung.");
});

// ============================================
// ENDPOINT KIỂM TRA THÔNG TIN DỊCH VỤ
// ============================================

app.MapGet("/", () =>
{
    return Results.Ok(new
    {
        service = "Booking.NotificationApi",
        chapter = "Bai 8",
        message = "Notification API dang hoat dong.",
        timestamp = DateTime.UtcNow
    });
});

// ============================================
// BÀI 8 - HEALTH CHECK
// ============================================

app.MapGet("/health", (NotificationHealth health) =>
{
    if (health.IsReady)
    {
        return Results.Ok(new
        {
            status = "Healthy",
            service = "Booking.NotificationApi",
            rabbitmq = "Connected",
            timestamp = DateTime.UtcNow
        });
    }

    return Results.Json(new
    {
        status = "Unhealthy",
        service = "Booking.NotificationApi",
        rabbitmq = "Disconnected",
        timestamp = DateTime.UtcNow
    },
    statusCode: StatusCodes.Status503ServiceUnavailable);
});

// ============================================
// BÀI 7 - TRA CỨU KẾT QUẢ THÔNG BÁO
// ============================================

app.MapGet("/api/notifications/{bookingId:int}",
    (int bookingId, NotificationStore store) =>
{
    var result = store.Get(bookingId);

    if (result is null)
    {
        return Results.NotFound(new
        {
            Message = "Chưa có kết quả đặt vé.",
            BookingId = bookingId
        });
    }

    return Results.Ok(result);
});

// ============================================
// BÀI 7 - SIGNALR HUB
// ============================================

app.MapHub<BookingHub>("/hubs/bookings");

// Khởi chạy Notification API
app.Run();

// ============================================
// SIGNALR HUB
// ============================================

public class BookingHub : Hub
{
    // Đăng ký theo dõi một đơn đặt vé
    public async Task JoinBooking(int bookingId)
    {
        await Groups.AddToGroupAsync(
            Context.ConnectionId,
            $"booking:{bookingId}");
    }

    // Hủy theo dõi đơn đặt vé
    public async Task LeaveBooking(int bookingId)
    {
        await Groups.RemoveFromGroupAsync(
            Context.ConnectionId,
            $"booking:{bookingId}");
    }
}

// ============================================
// BÀI 8 - TRẠNG THÁI HEALTH CHECK
// ============================================

public class NotificationHealth
{
    private volatile bool _isReady;

    public bool IsReady
    {
        get => _isReady;
        set => _isReady = value;
    }
}

// ============================================
// BÀI 7 - KHO LƯU KẾT QUẢ THÔNG BÁO
// ============================================

public class NotificationStore
{
    private readonly ConcurrentDictionary<int, BookingResult>
        _results = new();

    public void Save(BookingResult result)
    {
        _results[result.BookingId] = result;
    }

    public BookingResult? Get(int bookingId)
    {
        return _results.GetValueOrDefault(bookingId);
    }
}

// ============================================
// BÀI 7 + BÀI 8
// BACKGROUND SERVICE NHẬN EVENT RABBITMQ
// ============================================

public class NotificationWorker : BackgroundService
{
    private readonly ILogger<NotificationWorker> _logger;

    private readonly IHubContext<BookingHub> _hubContext;

    private readonly NotificationStore _store;

    private readonly IConfiguration _configuration;

    private readonly NotificationHealth _health;

    // Danh sách MessageId đã xử lý
    private readonly HashSet<string> _processedIds = new();

    public NotificationWorker(
        ILogger<NotificationWorker> logger,
        IHubContext<BookingHub> hubContext,
        NotificationStore store,
        IConfiguration configuration,
        NotificationHealth health)
    {
        _logger = logger;
        _hubContext = hubContext;
        _store = store;
        _configuration = configuration;
        _health = health;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        // ========================================
        // BÀI 8 - CẤU HÌNH BIẾN MÔI TRƯỜNG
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

        _logger.LogInformation(
            "[BAI 8] RabbitMQ Host: {Host}",
            rabbitHost);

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

            // Tự động phục hồi queue và binding
            TopologyRecoveryEnabled = true,

            NetworkRecoveryInterval =
                TimeSpan.FromSeconds(10),

            // Timeout kết nối
            RequestedConnectionTimeout =
                TimeSpan.FromSeconds(5)
        };

        // ========================================
        // BÀI 8 - KẾT NỐI VÀ THỬ LẠI KHI LỖI
        // ========================================

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ListenAsync(factory, stoppingToken);

                break;
            }
            catch (OperationCanceledException)
                when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _health.IsReady = false;

                _logger.LogError(
                    ex,
                    "[BAI 8] Khong the ket noi RabbitMQ. " +
                    "Thu lai sau 5 giay.");

                try
                {
                    await Task.Delay(
                        TimeSpan.FromSeconds(5),
                        stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }

        _health.IsReady = false;

        _logger.LogInformation(
            "[BAI 8] NotificationWorker da dung.");
    }

    // ============================================
    // HÀM LẮNG NGHE RABBITMQ
    // ============================================

    private async Task ListenAsync(
        ConnectionFactory factory,
        CancellationToken stoppingToken)
    {
        await using var connection =
            await factory.CreateConnectionAsync(
                stoppingToken);

        await using var channel =
            await connection.CreateChannelAsync(
                cancellationToken: stoppingToken);

        _logger.LogInformation(
            "[BAI 8] Ket noi RabbitMQ thanh cong.");

        // ========================================
        // BÀI 8 - THEO DÕI MẤT KẾT NỐI
        // ========================================

        connection.ConnectionShutdownAsync += (_, args) =>
        {
            _health.IsReady = false;

            _logger.LogWarning(
                "[BAI 8] RabbitMQ ngat ket noi: {Reason}",
                args.ReplyText);

            return Task.CompletedTask;
        };

        // Theo dõi phục hồi kết nối
        connection.RecoverySucceededAsync += (_, _) =>
        {
            _health.IsReady = channel.IsOpen;

            _logger.LogInformation(
                "[BAI 8] RabbitMQ da phuc hoi ket noi.");

            return Task.CompletedTask;
        };

        // ========================================
        // BÀI 7 - TOPIC EXCHANGE
        // ========================================

        await channel.ExchangeDeclareAsync(
            exchange: Topics.Exchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            cancellationToken: stoppingToken);

        // Giữ nguyên tên Queue của bài 7
        const string queueName = "booking.notifications";

        // ========================================
        // KHAI BÁO QUEUE BỀN VỮNG
        // ========================================

        await channel.QueueDeclareAsync(
            queue: queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        // ========================================
        // BINDING PATTERN
        // ========================================

        await channel.QueueBindAsync(
            queue: queueName,
            exchange: Topics.Exchange,
            routingKey: "booking.*",
            cancellationToken: stoppingToken);

        // Giới hạn số message chưa ACK
        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false,
            cancellationToken: stoppingToken);

        // Khởi tạo Consumer
        var consumer =
            new AsyncEventingBasicConsumer(channel);

        // ========================================
        // NHẬN SỰ KIỆN ĐẶT VÉ
        // ========================================

        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            try
            {
                var json = Encoding.UTF8.GetString(
                    eventArgs.Body.Span);

                var result =
                    JsonSerializer.Deserialize<BookingResult>(
                        json);

                // Kiểm tra dữ liệu hợp lệ
                if (result is null ||
                    result.BookingId <= 0 ||
                    string.IsNullOrWhiteSpace(result.MessageId) ||
                    result.Version != 1)
                {
                    _logger.LogWarning(
                        "[NACK] Event khong hop le.");

                    await channel.BasicNackAsync(
                        eventArgs.DeliveryTag,
                        multiple: false,
                        requeue: false,
                        cancellationToken: stoppingToken);

                    return;
                }

                // =================================
                // BÀI 7 - KIỂM TRA TRÙNG MESSAGE
                // =================================

                if (_processedIds.Contains(result.MessageId))
                {
                    _logger.LogInformation(
                        "[DUPLICATE] Bo qua MessageId={MessageId}",
                        result.MessageId);

                    await channel.BasicAckAsync(
                        eventArgs.DeliveryTag,
                        multiple: false,
                        cancellationToken: stoppingToken);

                    return;
                }

                // =================================
                // BÀI 8 - STRUCTURED LOGGING
                // =================================

                _logger.LogInformation(
                    "[SUBSCRIBER] MessageId={MessageId} | " +
                    "BookingId={BookingId} | " +
                    "RoutingKey={RoutingKey} | " +
                    "Status={Status}",
                    result.MessageId,
                    result.BookingId,
                    eventArgs.RoutingKey,
                    result.Status);

                // =================================
                // LƯU KẾT QUẢ THÔNG BÁO
                // =================================

                _store.Save(result);

                // =================================
                // SIGNALR - THÔNG BÁO REALTIME
                // =================================

                await _hubContext.Clients
                    .Group($"booking:{result.BookingId}")
                    .SendAsync(
                        "BookingCompleted",
                        result,
                        stoppingToken);

                // Ghi nhận sự kiện đã xử lý
                _processedIds.Add(result.MessageId);

                _logger.LogInformation(
                    "[SIGNALR] Da gui ket qua don #{BookingId}",
                    result.BookingId);
            }
            catch (JsonException ex)
            {
                _logger.LogWarning(
                    ex,
                    "[NACK] JSON khong hop le.");

                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: false,
                    cancellationToken: stoppingToken);

                return;
            }
            catch (Exception ex)
                when (!stoppingToken.IsCancellationRequested)
            {
                _logger.LogError(
                    ex,
                    "[BAI 8] Loi xu ly thong bao.");

                await Task.Delay(
                    TimeSpan.FromSeconds(3),
                    stoppingToken);

                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: true,
                    cancellationToken: stoppingToken);

                return;
            }

            // ====================================
            // MANUAL ACK SAU KHI XỬ LÝ
            // ====================================

            await channel.BasicAckAsync(
                eventArgs.DeliveryTag,
                multiple: false,
                cancellationToken: stoppingToken);

            _logger.LogInformation(
                "[ACK] Da xu ly thong bao thanh cong.");
        };

        // ========================================
        // ĐĂNG KÝ CONSUMER
        // ========================================

        await channel.BasicConsumeAsync(
            queue: queueName,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        // Đánh dấu dịch vụ sẵn sàng
        _health.IsReady = true;

        _logger.LogInformation(
            "[BAI 8] Notification API dang lang nghe RabbitMQ.");

        _logger.LogInformation(
            "Exchange: {Exchange}",
            Topics.Exchange);

        _logger.LogInformation(
            "Queue: {Queue}",
            queueName);

        _logger.LogInformation(
            "Binding: booking.*");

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
                "[BAI 8] Dang dung NotificationWorker...");
        }
        finally
        {
            _health.IsReady = false;
        }
    }
}