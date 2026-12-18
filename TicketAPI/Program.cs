using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using EventBooking.Grpc;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.SignalR;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using TicketAPI;
using TicketAPI.Hubs;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseSqlServer(builder.Configuration.GetConnectionString("DefaultConnection")));

builder.Services.AddSignalR();

// [BÀI 5] Đăng ký GrpcChannel và Client Stub dùng chung
builder.Services.AddSingleton(_ => GrpcChannel.ForAddress("http://localhost:5101"));
builder.Services.AddSingleton(provider =>
    new TicketValidator.TicketValidatorClient(provider.GetRequiredService<GrpcChannel>()));

var app = builder.Build();

// 1. Xem danh sách sự kiện và số vé còn lại
app.MapGet("/api/events", async (AppDbContext db) =>
    Results.Ok(await db.Events.ToListAsync()));

// [Bổ sung Đề 3] Xem chi tiết một sự kiện theo Id
app.MapGet("/api/events/{id:int}", async (int id, AppDbContext db) =>
{
    var ev = await db.Events.FindAsync(id);
    return ev is not null ? Results.Ok(ev) : Results.NotFound(new { Message = "Không tìm thấy sự kiện." });
});

// 2. Gửi yêu cầu đặt vé -> Gọi gRPC nội bộ thẩm định -> Lưu Pending -> Bắn RabbitMQ -> Trả HTTP 202 Accepted (Chương 6)
app.MapPost("/api/bookings", async (
    BookingRequest request,
    AppDbContext db,
    TicketValidator.TicketValidatorClient validatorClient,
    CancellationToken httpCancellationToken) =>
{
    var ev = await db.Events.FindAsync(request.EventId);
    if (ev is null)
        return Results.NotFound(new { Message = "Không tìm thấy sự kiện." });

    ValidateBookingReply validationReply;
    try
    {
        validationReply = await validatorClient.ValidateBookingAsync(
            new ValidateBookingRequest
            {
                EventId = request.EventId,
                CustomerName = request.CustomerName,
                Quantity = request.Quantity,
                AvailableTickets = ev.AvailableTickets
            },
            deadline: DateTime.UtcNow.AddSeconds(5),
            cancellationToken: httpCancellationToken);
    }
    catch (RpcException ex) when (ex.StatusCode is StatusCode.InvalidArgument or StatusCode.FailedPrecondition)
    {
        return Results.BadRequest(new { Message = $"Từ chối từ gRPC Validator: {ex.Status.Detail}" });
    }
    catch (RpcException)
    {
        return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
    }

    var booking = new Booking
    {
        EventId = request.EventId,
        CustomerName = request.CustomerName,
        Quantity = request.Quantity,
        Status = "Pending",
        CreatedAt = DateTime.UtcNow
    };

    db.Bookings.Add(booking);
    await db.SaveChangesAsync(httpCancellationToken);

    var factory = new ConnectionFactory { HostName = "localhost" };
    await using var connection = await factory.CreateConnectionAsync(httpCancellationToken);
    await using var channel = await connection.CreateChannelAsync(cancellationToken: httpCancellationToken);

    await channel.QueueDeclareAsync(
        queue: "booking_queue",
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: null,
        cancellationToken: httpCancellationToken);

    var messagePayload = JsonSerializer.Serialize(new { BookingId = booking.Id });
    var body = Encoding.UTF8.GetBytes(messagePayload);
    var properties = new BasicProperties
    {
        ContentType = "application/json",
        MessageId = booking.Id.ToString(),
        Persistent = true
    };

    await channel.BasicPublishAsync(
        exchange: string.Empty,
        routingKey: "booking_queue",
        mandatory: false,
        basicProperties: properties,
        body: body,
        cancellationToken: httpCancellationToken);

    // [BÀI 6] Trả về HTTP 202 Accepted đúng chuẩn xử lý bất đồng bộ
    var statusUrl = $"/api/bookings/{booking.Id}";
    return Results.Accepted(statusUrl, new
    {
        booking.Id,
        booking.EventId,
        booking.CustomerName,
        booking.Quantity,
        booking.Status,
        StatusUrl = statusUrl,
        validationReply.TotalAmount,
        validationReply.ValidationNote
    });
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
    Results.Ok(await db.Bookings.OrderByDescending(b => b.CreatedAt).ToListAsync()));

// [Bổ sung Đề 3] Tra cứu danh sách vé của một người dùng
app.MapGet("/api/users/{userId}/bookings", async (string userId, AppDbContext db) =>
{
    var userBookings = await db.Bookings
        .Where(b => b.CustomerName == userId)
        .OrderByDescending(b => b.CreatedAt)
        .ToListAsync();
    return Results.Ok(userBookings);
});

// [BÀI 3] Endpoint nội bộ nhận kết quả từ Worker và đẩy SignalR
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

app.MapHub<BookingHub>("/hubs/bookings");

// [BÀI 4] Endpoint GraphQL
app.MapPost("/graphql", async (GraphqlRequest request, AppDbContext db) =>
{
    if (string.IsNullOrWhiteSpace(request.Query))
        return Results.BadRequest(GraphqlResponse.FromError("Truy van GraphQL khong duoc rong."));

    var requestedFields = ParseEventFields(request.Query);
    if (requestedFields.Count == 0)
        return Results.BadRequest(GraphqlResponse.FromError("Truy van can co dang: query { events { id name availableTickets } }."));

    var supportedFields = new HashSet<string>(StringComparer.Ordinal)
    {
        "id", "name", "eventDate", "totalTickets", "availableTickets"
    };

    var unsupported = requestedFields.Where(f => !supportedFields.Contains(f)).ToArray();
    if (unsupported.Length > 0)
        return Results.BadRequest(GraphqlResponse.FromError(
            $"Truong khong ho tro: {string.Join(", ", unsupported)}. Cac truong ho tro: {string.Join(", ", supportedFields)}"));

    var allEvents = await db.Events.ToListAsync();
    var shapedEvents = allEvents.Select(e => ShapeEvent(e, requestedFields)).ToArray();

    return Results.Ok(GraphqlResponse.FromData(new Dictionary<string, object?> { ["events"] = shapedEvents }));
});

app.Run();

static List<string> ParseEventFields(string query)
{
    var normalized = Regex.Replace(query, @"\s+", " ");
    var match = Regex.Match(normalized, @"events\s*\{\s*(?<fields>[A-Za-z\s]+?)\s*\}", RegexOptions.IgnoreCase);
    if (!match.Success) return [];
    return match.Groups["fields"].Value
        .Split(' ', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
        .Distinct(StringComparer.Ordinal)
        .ToList();
}

static Dictionary<string, object?> ShapeEvent(Event ev, List<string> fields)
{
    var shaped = new Dictionary<string, object?>();
    foreach (var field in fields)
    {
        shaped[field] = field switch
        {
            "id" => ev.Id,
            "name" => ev.Name,
            "eventDate" => ev.EventDate,
            "totalTickets" => ev.TotalTickets,
            "availableTickets" => ev.AvailableTickets,
            _ => null
        };
    }
    return shaped;
}

record BookingRequest(int EventId, string CustomerName, int Quantity);
record BookingStatusNotification(int BookingId, int EventId, string Status, string Message, DateTime UpdatedAt);
record GraphqlRequest(string Query);
sealed record GraphqlResponse(Dictionary<string, object?>? Data, string[]? Errors)
{
    public bool HasErrors => Errors is { Length: > 0 };
    public static GraphqlResponse FromData(Dictionary<string, object?> data) => new(data, null);
    public static GraphqlResponse FromError(string message) => new(null, [message]);
}