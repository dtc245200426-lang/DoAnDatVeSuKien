using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using TicketAPI;
using TicketAPI.Hubs;

var builder = WebApplication.CreateBuilder(args);

// Kết nối SQL Server
builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseSqlServer(builder.Configuration.GetConnectionString("DefaultConnection")));

// [BÀI 3] Đăng ký dịch vụ SignalR
builder.Services.AddSignalR();

var app = builder.Build();

// 1. Xem danh sách sự kiện và số vé còn lại
app.MapGet("/api/events", async (AppDbContext db) =>
{
    var events = await db.Events.ToListAsync();
    return Results.Ok(events);
});

// 2. Gửi yêu cầu đặt vé mới -> Lưu Pending -> Gửi message vào RabbitMQ
app.MapPost("/api/bookings", async (BookingRequest request, AppDbContext db) =>
{
    var ev = await db.Events.FindAsync(request.EventId);
    if (ev is null)
        return Results.NotFound(new { Message = "Không tìm thấy sự kiện." });

    if (request.Quantity <= 0)
        return Results.BadRequest(new { Message = "Số lượng vé phải lớn hơn 0." });

    if (ev.AvailableTickets < request.Quantity)
        return Results.BadRequest(new { Message = "Không đủ số lượng vé còn lại." });

    var booking = new Booking
    {
        EventId = request.EventId,
        CustomerName = request.CustomerName,
        Quantity = request.Quantity,
        Status = "Pending",
        CreatedAt = DateTime.UtcNow
    };

    db.Bookings.Add(booking);
    await db.SaveChangesAsync();

    // Bắn tin nhắn chứa thông tin đơn đặt vé vào hàng đợi RabbitMQ
    var factory = new ConnectionFactory { HostName = "localhost" };
    await using var connection = await factory.CreateConnectionAsync();
    await using var channel = await connection.CreateChannelAsync();

    await channel.QueueDeclareAsync(
        queue: "booking_queue",
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: null);

    var messagePayload = JsonSerializer.Serialize(new { BookingId = booking.Id });
    var body = Encoding.UTF8.GetBytes(messagePayload);

    await channel.BasicPublishAsync(
        exchange: string.Empty,
        routingKey: "booking_queue",
        body: body);

    return Results.Created($"/api/bookings/{booking.Id}", booking);
});

// 3. Theo dõi trạng thái một đơn đặt vé theo Id
app.MapGet("/api/bookings/{id:int}", async (int id, AppDbContext db) =>
{
    var booking = await db.Bookings.FindAsync(id);
    return booking is not null
        ? Results.Ok(booking)
        : Results.NotFound(new { Message = "Không tìm thấy đơn đặt vé." });
});

// 4. Xem danh sách tất cả vé đã đặt
app.MapGet("/api/bookings", async (AppDbContext db) =>
{
    var bookings = await db.Bookings.OrderByDescending(b => b.CreatedAt).ToListAsync();
    return Results.Ok(bookings);
});

// [BÀI 3] Endpoint nội bộ để BookingWorker báo kết quả sang TicketAPI, sau đó API đẩy SignalR về Client
app.MapPost("/api/internal/bookings/{id:int}/notify", async (
    int id,
    BookingStatusNotification notification,
    IHubContext<BookingHub> hubContext) =>
{
    await hubContext.Clients
        .Group($"booking:{id}")
        .SendAsync("BookingStatusChanged", notification);

    return Results.Ok(new { Notified = true });
});

// [BÀI 3] Ánh xạ tuyến SignalR Hub
app.MapHub<BookingHub>("/hubs/bookings");

app.Run();

record BookingRequest(int EventId, string CustomerName, int Quantity);
record BookingStatusNotification(int BookingId, int EventId, string Status, string Message, DateTime UpdatedAt);