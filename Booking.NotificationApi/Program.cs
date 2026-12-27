
using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

// ============================================
// BÀI 7.3 - RABBITMQ VÀ SIGNALR
// Đề tài 03: Hệ thống đặt vé sự kiện phân tán
// ============================================

var builder = WebApplication.CreateBuilder(args);

// Đăng ký SignalR
builder.Services.AddSignalR();

// Đăng ký kho lưu kết quả thông báo
builder.Services.AddSingleton<NotificationStore>();

// Đăng ký dịch vụ nhận sự kiện RabbitMQ
builder.Services.AddHostedService<NotificationWorker>();

var app = builder.Build();

// Kiểm tra trạng thái Notification API
app.MapGet("/", () =>
    "Booking Notification API - Bai 7.3");

// Tra cứu kết quả đặt vé
app.MapGet("/api/notifications/{bookingId:int}",
    (int bookingId, NotificationStore store) =>
    {
        var result = store.Get(bookingId);

        return result is null
            ? (IResult)Results.NotFound()
            : Results.Ok(result);
    });

// Đăng ký SignalR Hub
app.MapHub<BookingHub>("/hubs/bookings");

app.Run();

// ============================================
// SIGNALR HUB
// ============================================

public class BookingHub : Hub
{
    // Khách hàng đăng ký theo dõi một đơn đặt vé
    public async Task JoinBooking(int bookingId)
    {
        await Groups.AddToGroupAsync(
            Context.ConnectionId,
            $"booking:{bookingId}");
    }
}

// ============================================
// KHO LƯU KẾT QUẢ THÔNG BÁO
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
        return _results.TryGetValue(
            bookingId, out var result)
            ? result
            : null;
    }
}

// ============================================
// RABBITMQ EVENT SUBSCRIBER
// ============================================

public class NotificationWorker : BackgroundService
{
    private readonly ILogger<NotificationWorker> _logger;

    private readonly NotificationStore _store;

    private readonly IHubContext<BookingHub> _hub;

    public NotificationWorker(
        ILogger<NotificationWorker> logger,
        NotificationStore store,
        IHubContext<BookingHub> hub)
    {
        _logger = logger;
        _store = store;
        _hub = hub;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = "localhost"
        };

        await using var connection =
            await factory.CreateConnectionAsync(stoppingToken);

        await using var channel =
            await connection.CreateChannelAsync(
                cancellationToken: stoppingToken);

        // Khai báo Topic Exchange
        await channel.ExchangeDeclareAsync(
            exchange: Topics.Exchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false);

        // Queue riêng của Notification API
        const string queueName = "booking.notifications";

        await channel.QueueDeclareAsync(
            queue: queueName,
            durable: true,
            exclusive: false,
            autoDelete: false);

        // Nhận các sự kiện kết quả đặt vé
        await channel.QueueBindAsync(
            queue: queueName,
            exchange: Topics.Exchange,
            routingKey: "booking.*");

        var processedIds = new HashSet<string>();

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, args) =>
        {
            try
            {
                var result =
                    JsonSerializer.Deserialize<BookingResult>(
                        args.Body.Span);

                // Kiểm tra dữ liệu sự kiện
                if (result is null ||
                    string.IsNullOrWhiteSpace(result.MessageId) ||
                    result.BookingId <= 0)
                {
                    await channel.BasicNackAsync(
                        args.DeliveryTag,
                        multiple: false,
                        requeue: false);

                    return;
                }

                // Chống xử lý trùng lặp
                if (processedIds.Contains(result.MessageId))
                {
                    _logger.LogInformation(
                        "[DUPLICATE] {MessageId}",
                        result.MessageId);

                    await channel.BasicAckAsync(
                        args.DeliveryTag,
                        multiple: false);

                    return;
                }

                // Lưu kết quả đặt vé
                _store.Save(result);

                _logger.LogInformation(
                    "[RABBITMQ] BookingId={BookingId}, Status={Status}",
                    result.BookingId,
                    result.Status);

                // Gửi kết quả realtime đến đúng nhóm khách hàng
                await _hub.Clients
                    .Group($"booking:{result.BookingId}")
                    .SendAsync(
                        "BookingCompleted",
                        result,
                        stoppingToken);

                _logger.LogInformation(
                    "[SIGNALR] Da gui thong bao don #{BookingId}",
                    result.BookingId);

                processedIds.Add(result.MessageId);

                // ACK sau khi xử lý sự kiện
                await channel.BasicAckAsync(
                    args.DeliveryTag,
                    multiple: false);

                _logger.LogInformation(
                    "[ACK] Xu ly thanh cong.");
            }
            catch (JsonException ex)
            {
                _logger.LogError(ex, "Du lieu JSON khong hop le.");

                await channel.BasicNackAsync(
                    args.DeliveryTag,
                    multiple: false,
                    requeue: false);
            }
            catch (Exception ex)
                when (!stoppingToken.IsCancellationRequested)
            {
                _logger.LogError(ex, "Loi xu ly thong bao.");

                await Task.Delay(3000, stoppingToken);

                await channel.BasicNackAsync(
                    args.DeliveryTag,
                    multiple: false,
                    requeue: true);
            }
        };

        // Bắt đầu nhận sự kiện
        await channel.BasicConsumeAsync(
            queue: queueName,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        _logger.LogInformation(
            "Notification API dang lang nghe RabbitMQ.");

        _logger.LogInformation(
            "Exchange: {Exchange}", Topics.Exchange);

        _logger.LogInformation(
            "Queue: {Queue}", queueName);

        _logger.LogInformation(
            "Binding: booking.*");

        await Task.Delay(
            Timeout.InfiniteTimeSpan,
            stoppingToken);
    }
}
