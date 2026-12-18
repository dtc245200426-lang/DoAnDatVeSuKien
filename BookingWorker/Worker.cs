using System.Net.Http.Json;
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
    private readonly HttpClient _httpClient = new();

    public Worker(
        ILogger<Worker> logger,
        IServiceScopeFactory scopeFactory,
        IConfiguration configuration)
    {
        _logger = logger;
        _scopeFactory = scopeFactory;
        _configuration = configuration;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var rabbitHost = Environment.GetEnvironmentVariable("RabbitMq__HostName")
            ?? _configuration["RabbitMq:HostName"]
            ?? "localhost";

        var factory = new ConnectionFactory
        {
            HostName = rabbitHost,
            AutomaticRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(10)
        };

        await using var connection = await factory.CreateConnectionAsync(stoppingToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: "booking_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        // Chương 6: Giới hạn mỗi worker chỉ giữ tối đa 1 tin nhắn chưa ACK (Competing Consumers)
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            BookingMessage? payload;
            try
            {
                var json = Encoding.UTF8.GetString(eventArgs.Body.Span);
                payload = JsonSerializer.Deserialize<BookingMessage>(json);
            }
            catch (JsonException)
            {
                payload = null;
            }

            if (payload is null)
            {
                _logger.LogWarning("[PID {Pid}] Thong diep JSON hong -> NACK (requeue: false).", Environment.ProcessId);
                await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
                return;
            }

            _logger.LogInformation(
                "[PID {Pid}] Nhan don #{BookingId} | redelivered={Redelivered}",
                Environment.ProcessId,
                payload.BookingId,
                eventArgs.Redelivered);

            // Mô phỏng xử lý nền mất 2 giây (dễ quan sát bất đồng bộ và thử ngắt giữa chừng)
            await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);

            using var scope = _scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

            var booking = await db.Bookings.FindAsync([payload.BookingId], stoppingToken);
            if (booking is not null)
            {
                var ev = await db.Events.FindAsync([booking.EventId], stoppingToken);
                string messageText;

                if (ev is not null && ev.AvailableTickets >= booking.Quantity)
                {
                    ev.AvailableTickets -= booking.Quantity;
                    booking.Status = "Confirmed";
                    messageText = $"Đặt vé thành công ({booking.Quantity} vé). Sự kiện còn lại {ev.AvailableTickets} vé.";
                    _logger.LogInformation(
                        "[PID {Pid}] Đơn #{BookingId}: XÁC NHẬN thành công ({Qty} vé). Vé còn lại: {Remaining}",
                        Environment.ProcessId, booking.Id, booking.Quantity, ev.AvailableTickets);
                }
                else
                {
                    booking.Status = "Rejected";
                    messageText = "Rất tiếc, không đủ số lượng vé còn lại.";
                    _logger.LogWarning(
                        "[PID {Pid}] Đơn #{BookingId}: TỪ CHỐI do không đủ vé.",
                        Environment.ProcessId, booking.Id);
                }

                await db.SaveChangesAsync(stoppingToken);

                // Đẩy thông báo thời gian thực qua SignalR (thông qua API nội bộ)
                var apiBaseUrl = _configuration["TicketApi:BaseUrl"] ?? "http://localhost:5053";
                try
                {
                    await _httpClient.PostAsJsonAsync(
                        $"{apiBaseUrl}/api/internal/notify",
                        new BookingStatusNotification(booking.Id, booking.EventId, booking.Status, messageText, DateTime.UtcNow),
                        stoppingToken);
                }
                catch (Exception ex)
                {
                    _logger.LogWarning("Không gửi được thông báo SignalR: {Error}", ex.Message);
                }
            }

            // Chỉ ACK sau khi đã xử lý và lưu DB xong
            await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
        };

        await channel.BasicConsumeAsync(
            queue: "booking_queue",
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        _logger.LogInformation(
            "BookingWorker [PID {Pid}] đã sẵn sàng lắng nghe hàng đợi booking_queue...",
            Environment.ProcessId);

        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
    }

    private record BookingMessage(int BookingId);
    private record BookingStatusNotification(int BookingId, int EventId, string Status, string Message, DateTime UpdatedAt);
}