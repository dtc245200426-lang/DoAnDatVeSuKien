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

// ============================================
// BÀI 8.2 - CẤU HÌNH VẬN HÀNH HỆ THỐNG
// Đề tài 03: Hệ thống đặt vé sự kiện phân tán
// ============================================

// Graceful Shutdown - Dừng ứng dụng an toàn
builder.Services.Configure<HostOptions>(options =>
{
    options.ShutdownTimeout = TimeSpan.FromSeconds(30);
});

// ============================================
// KẾT NỐI SQL SERVER
// ============================================

builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseSqlServer(
        builder.Configuration.GetConnectionString(
            "DefaultConnection")));

// ============================================
// BÀI 3 - ĐĂNG KÝ SIGNALR
// ============================================

builder.Services.AddSignalR();

// ============================================
// BÀI 5 + BÀI 8 - CẤU HÌNH GRPC
// ============================================

// Đọc địa chỉ gRPC từ biến môi trường
// Windows: http://localhost:5101
// Docker: http://validator:5101

builder.Services.AddSingleton(_ =>
    GrpcChannel.ForAddress(
        builder.Configuration["Grpc:Url"]
        ?? "http://localhost:5101"));

builder.Services.AddSingleton(provider =>
    new TicketValidator.TicketValidatorClient(
        provider.GetRequiredService<GrpcChannel>()));

var app = builder.Build();

// ============================================
// BÀI 8 - GHI LOG VÒNG ĐỜI ỨNG DỤNG
// ============================================

app.Lifetime.ApplicationStarted.Register(() =>
{
    app.Logger.LogInformation(
        "[BAI 8] TicketAPI da khoi dong.");
});

app.Lifetime.ApplicationStopping.Register(() =>
{
    app.Logger.LogInformation(
        "[BAI 8] TicketAPI dang dung an toan...");
});

// ============================================
// BÀI 8 - KHỞI TẠO DATABASE TRONG DOCKER
// ============================================

// Chỉ chạy khi bật cấu hình Lab8:Initialize
if (builder.Configuration.GetValue<bool>("Lab8:Initialize"))
{
    using var scope = app.Services.CreateScope();

    var db = scope.ServiceProvider
        .GetRequiredService<AppDbContext>();

    // Bảo vệ database của các bài trước
    if (db.Database.GetDbConnection().Database
        != "TicketBookingLab8")
    {
        throw new InvalidOperationException(
            "Bai 8 phai su dung database TicketBookingLab8.");
    }

    // Tạo database và các bảng nếu chưa có
    await db.Database.EnsureCreatedAsync();

    // Tạo dữ liệu mẫu khi database chưa có sự kiện
    if (!await db.Events.AnyAsync())
    {
        db.Events.Add(new Event
        {
            Name = "Dem nhac Bai 8",
            TotalTickets = 100,
            AvailableTickets = 100,
            EventDate = DateTime.UtcNow.Date.AddDays(30)
        });

        await db.SaveChangesAsync();

        app.Logger.LogInformation(
            "[BAI 8] Da khoi tao du lieu su kien.");
    }
}

// ============================================
// BÀI 8.2 - HEALTH CHECK
// ============================================

app.MapGet("/health", () =>
    Results.Ok(new
    {
        status = "Healthy",
        service = "TicketAPI",
        timestamp = DateTime.UtcNow
    }));

// ============================================
// 1. XEM DANH SÁCH SỰ KIỆN
// ============================================

app.MapGet("/api/events", async (AppDbContext db) =>
{
    var events = await db.Events.ToListAsync();

    return Results.Ok(events);
});

// ============================================
// 2. XEM CHI TIẾT SỰ KIỆN THEO ID
// ============================================

app.MapGet("/api/events/{id:int}",
    async (int id, AppDbContext db) =>
{
    var ev = await db.Events.FindAsync(id);

    return ev is not null
        ? Results.Ok(ev)
        : Results.NotFound(new
        {
            Message = "Không tìm thấy sự kiện."
        });
});

// ============================================
// 3. GỬI YÊU CẦU ĐẶT VÉ
// BÀI 5: gRPC
// BÀI 6: RabbitMQ - HTTP 202 Accepted
// BÀI 8: Timeout, Publisher Confirms, HTTP 503
// ============================================

app.MapPost("/api/bookings", async (
    BookingRequest request,
    AppDbContext db,
    TicketValidator.TicketValidatorClient validatorClient,
    CancellationToken httpCancellationToken) =>
{
    // Kiểm tra sự kiện tồn tại
    var ev = await db.Events.FindAsync(request.EventId);

    if (ev is null)
    {
        return Results.NotFound(new
        {
            Message = "Không tìm thấy sự kiện."
        });
    }

    // ========================================
    // BÀI 5 - GỌI GRPC KIỂM TRA ĐẶT VÉ
    // ========================================

    ValidateBookingReply validationReply;

    try
    {
        validationReply =
            await validatorClient.ValidateBookingAsync(
                new ValidateBookingRequest
                {
                    EventId = request.EventId,
                    CustomerName = request.CustomerName,
                    Quantity = request.Quantity,
                    AvailableTickets = ev.AvailableTickets
                },

                // Bài 8 - Timeout gRPC 5 giây
                deadline: DateTime.UtcNow.AddSeconds(5),

                cancellationToken: httpCancellationToken);
    }
    catch (RpcException ex)
        when (ex.StatusCode is StatusCode.InvalidArgument
            or StatusCode.FailedPrecondition)
    {
        return Results.BadRequest(new
        {
            Message = $"Từ chối từ gRPC Validator: " +
                      $"{ex.Status.Detail}"
        });
    }
    catch (RpcException)
    {
        return Results.StatusCode(
            StatusCodes.Status503ServiceUnavailable);
    }

    // ========================================
    // TẠO ĐƠN ĐẶT VÉ TRẠNG THÁI PENDING
    // ========================================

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

    // ========================================
    // BÀI 8 - TIMEOUT KẾT NỐI RABBITMQ
    // ========================================

    using var timeout =
        CancellationTokenSource.CreateLinkedTokenSource(
            httpCancellationToken);

    timeout.CancelAfter(TimeSpan.FromSeconds(5));

    try
    {
        // ====================================
        // BÀI 8 - ĐỌC BIẾN MÔI TRƯỜNG
        // ====================================

        var factory = new ConnectionFactory
        {
            HostName =
                Environment.GetEnvironmentVariable(
                    "RabbitMq__HostName")
                ?? "localhost",

            UserName =
                Environment.GetEnvironmentVariable(
                    "RabbitMq__UserName")
                ?? "guest",

            Password =
                Environment.GetEnvironmentVariable(
                    "RabbitMq__Password")
                ?? "guest"
        };

        // Khởi tạo kết nối RabbitMQ
        await using var connection =
            await factory.CreateConnectionAsync(
                timeout.Token);

        // ====================================
        // BÀI 8 - PUBLISHER CONFIRMS
        // ====================================

        await using var channel =
            await connection.CreateChannelAsync(
                new CreateChannelOptions(true, true),
                timeout.Token);

        // ====================================
        // BÀI 6 - KHAI BÁO HÀNG ĐỢI
        // ====================================

        await channel.QueueDeclareAsync(
            queue: "booking_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: timeout.Token);

        // Chuyển dữ liệu thành JSON
        var messagePayload =
            JsonSerializer.Serialize(new
            {
                BookingId = booking.Id
            });

        var body = Encoding.UTF8.GetBytes(
            messagePayload);

        // Cấu hình thuộc tính thông điệp
        var properties = new BasicProperties
        {
            ContentType = "application/json",
            MessageId = booking.Id.ToString(),
            Persistent = true
        };

        // ====================================
        // GỬI YÊU CẦU VÀO RABBITMQ
        // ====================================

        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: "booking_queue",
            mandatory: true,
            basicProperties: properties,
            body: body,
            cancellationToken: timeout.Token);
    }
    catch (Exception ex)
        when (!httpCancellationToken.IsCancellationRequested
            && ex is
                RabbitMQ.Client.Exceptions.BrokerUnreachableException
                or IOException
                or TimeoutException
                or OperationCanceledException
                or RabbitMQ.Client.Exceptions.PublishException)
    {
        // ====================================
        // BÀI 8 - XỬ LÝ LỖI RABBITMQ
        // ====================================

        app.Logger.LogWarning(
            ex,
            "[BAI 8] Booking {Id}: publish not confirmed",
            booking.Id);

        // Trả HTTP 503 khi không xác nhận được publish
        return Results.Json(new
        {
            booking.Id,
            booking.Status,

            Message =
                "Không xác nhận được việc gửi RabbitMQ. " +
                "Kiểm tra mã đơn trước khi đặt lại."
        },
        statusCode: StatusCodes.Status503ServiceUnavailable);
    }

    // ========================================
    // BÀI 8 - STRUCTURED LOGGING
    // ========================================

    app.Logger.LogInformation(
        "[BAI 8] Da gui don #{BookingId} vao booking_queue",
        booking.Id);

    // ========================================
    // BÀI 6 - TRẢ HTTP 202 ACCEPTED
    // ========================================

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

// ============================================
// 4. THEO DÕI TRẠNG THÁI ĐƠN ĐẶT VÉ
// ============================================

app.MapGet("/api/bookings/{id:int}",
    async (int id, AppDbContext db) =>
{
    var booking = await db.Bookings.FindAsync(id);

    return booking is not null
        ? Results.Ok(booking)
        : Results.NotFound(new
        {
            Message = "Không tìm thấy đơn đặt vé."
        });
});

// ============================================
// 5. XEM DANH SÁCH TẤT CẢ ĐƠN ĐẶT VÉ
// ============================================

app.MapGet("/api/bookings", async (AppDbContext db) =>
{
    var bookings = await db.Bookings
        .OrderByDescending(b => b.CreatedAt)
        .ToListAsync();

    return Results.Ok(bookings);
});

// ============================================
// 6. TRA CỨU VÉ CỦA MỘT NGƯỜI DÙNG
// ============================================

app.MapGet("/api/users/{userId}/bookings",
    async (string userId, AppDbContext db) =>
{
    var userBookings = await db.Bookings
        .Where(b => b.CustomerName == userId)
        .OrderByDescending(b => b.CreatedAt)
        .ToListAsync();

    return Results.Ok(userBookings);
});

// ============================================
// BÀI 3 - ENDPOINT THÔNG BÁO NỘI BỘ
// ============================================

app.MapPost("/api/internal/bookings/{id:int}/notify",
    async (
        int id,
        BookingStatusNotification notification,
        IHubContext<BookingHub> hubContext) =>
{
    await hubContext.Clients
        .Group($"booking:{id}")
        .SendAsync(
            "BookingStatusChanged",
            notification);

    return Results.Ok(new
    {
        Notified = true
    });
});

// Đăng ký SignalR Hub
app.MapHub<BookingHub>("/hubs/bookings");

// ============================================
// BÀI 4 - GRAPHQL
// ============================================

app.MapPost("/graphql", async (
    GraphqlRequest request,
    AppDbContext db) =>
{
    if (string.IsNullOrWhiteSpace(request.Query))
    {
        return Results.BadRequest(
            GraphqlResponse.FromError(
                "Truy van GraphQL khong duoc rong."));
    }

    var requestedFields =
        ParseEventFields(request.Query);

    if (requestedFields.Count == 0)
    {
        return Results.BadRequest(
            GraphqlResponse.FromError(
                "Truy van can co dang: " +
                "query { events { id name availableTickets } }."));
    }

    var supportedFields =
        new HashSet<string>(StringComparer.Ordinal)
        {
            "id",
            "name",
            "eventDate",
            "totalTickets",
            "availableTickets"
        };

    var unsupported = requestedFields
        .Where(f => !supportedFields.Contains(f))
        .ToArray();

    if (unsupported.Length > 0)
    {
        return Results.BadRequest(
            GraphqlResponse.FromError(
                $"Truong khong ho tro: " +
                $"{string.Join(", ", unsupported)}. " +
                $"Cac truong ho tro: " +
                $"{string.Join(", ", supportedFields)}"));
    }

    var allEvents = await db.Events.ToListAsync();

    var shapedEvents = allEvents
        .Select(e => ShapeEvent(e, requestedFields))
        .ToArray();

    return Results.Ok(
        GraphqlResponse.FromData(
            new Dictionary<string, object?>
            {
                ["events"] = shapedEvents
            }));
});

// ============================================
// KHỞI CHẠY ỨNG DỤNG
// ============================================

app.Run();

// ============================================
// CÁC HÀM HỖ TRỢ GRAPHQL
// ============================================

static List<string> ParseEventFields(string query)
{
    var normalized =
        Regex.Replace(query, @"\s+", " ");

    var match = Regex.Match(
        normalized,
        @"events\s*\{\s*(?<fields>[A-Za-z\s]+?)\s*\}",
        RegexOptions.IgnoreCase);

    if (!match.Success)
    {
        return [];
    }

    return match.Groups["fields"].Value
        .Split(
            ' ',
            StringSplitOptions.RemoveEmptyEntries
            | StringSplitOptions.TrimEntries)
        .Distinct(StringComparer.Ordinal)
        .ToList();
}

static Dictionary<string, object?> ShapeEvent(
    Event ev,
    List<string> fields)
{
    var shaped =
        new Dictionary<string, object?>();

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

// ============================================
// KHAI BÁO DTO VÀ RECORD
// ============================================

record BookingRequest(
    int EventId,
    string CustomerName,
    int Quantity);

record BookingStatusNotification(
    int BookingId,
    int EventId,
    string Status,
    string Message,
    DateTime UpdatedAt);

record GraphqlRequest(
    string Query);

sealed record GraphqlResponse(
    Dictionary<string, object?>? Data,
    string[]? Errors)
{
    public bool HasErrors =>
        Errors is { Length: > 0 };

    public static GraphqlResponse FromData(
        Dictionary<string, object?> data)
    {
        return new(data, null);
    }

    public static GraphqlResponse FromError(
        string message)
    {
        return new(null, [message]);
    }
}