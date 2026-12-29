using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.SignalR.Client;

// ============================================
// BÀI 8.2 - 8.3
// REALTIME CLIENT - TIMEOUT - RETRY - SIGNALR
// Đề tài 03: Hệ thống đặt vé sự kiện phân tán
// ============================================

Console.WriteLine("========================================");
Console.WriteLine("HE THONG DAT VE SU KIEN PHAN TAN");
Console.WriteLine("BAI 8 - REALTIME CLIENT");
Console.WriteLine("========================================");

// ============================================
// BÀI 8 - ĐỌC CẤU HÌNH BIẾN MÔI TRƯỜNG
// ============================================

// Địa chỉ TicketAPI
var apiUrl =
    Environment.GetEnvironmentVariable("ApiUrl")
    ?? "http://localhost:5055";

// Địa chỉ Notification API
var notificationUrl =
    Environment.GetEnvironmentVariable("NotificationUrl")
    ?? "http://localhost:5300";

// Thời gian chờ kết quả SignalR
var waitSeconds = int.TryParse(
    Environment.GetEnvironmentVariable("WaitSeconds"),
    out var configuredWait)
        ? Math.Clamp(configuredWait, 1, 120)
        : 15;

Console.WriteLine($"TicketAPI: {apiUrl}");

Console.WriteLine(
    $"NotificationAPI: {notificationUrl}");

Console.WriteLine(
    $"Timeout: {waitSeconds} giay");

// ============================================
// BÀI 8 - GRACEFUL SHUTDOWN
// ============================================

using var stop = new CancellationTokenSource();

Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;

    Console.WriteLine(
        "[BAI 8] Dang dung Client an toan...");

    stop.Cancel();
};

var token = stop.Token;

// ============================================
// BÀI 8 - CẤU HÌNH HTTP CLIENT
// ============================================

using var http = new HttpClient
{
    Timeout = TimeSpan.FromSeconds(5)
};

// ============================================
// CHỌN CHẾ ĐỘ HOẠT ĐỘNG
// ============================================

var mode = args.FirstOrDefault();

if (mode is null)
{
    Console.WriteLine();
    Console.WriteLine("Nhap new de dat ve moi.");
    Console.WriteLine("Hoac nhap ma don de theo doi.");

    Console.Write("Lua chon: ");

    mode = Console.ReadLine();
}

if (mode != "new" &&
    (!int.TryParse(mode, out var id) || id <= 0))
{
    Console.WriteLine(
        "Ma don khong hop le.");

    return;
}

var bookingId =
    mode == "new" ? 0 : int.Parse(mode!);

// Biến chờ kết quả bất đồng bộ
var completion =
    new TaskCompletionSource<BookingResult>(
        TaskCreationOptions.RunContinuationsAsynchronously);

// ============================================
// BÀI 7 + BÀI 8 - KẾT NỐI SIGNALR
// ============================================

await using var connection =
    new HubConnectionBuilder()

        .WithUrl(
            $"{notificationUrl}/hubs/bookings")

        // Tự động kết nối lại khi mất kết nối
        .WithAutomaticReconnect(new[]
        {
            TimeSpan.Zero,
            TimeSpan.FromSeconds(2),
            TimeSpan.FromSeconds(5),
            TimeSpan.FromSeconds(10)
        })

        .Build();

// ============================================
// NHẬN KẾT QUẢ TỪ SIGNALR
// ============================================

connection.On<BookingResult>(
    "BookingCompleted",
    result =>
    {
        if (result.BookingId == bookingId)
        {
            completion.TrySetResult(result);
        }
    });

// ============================================
// BÀI 8 - XỬ LÝ MẤT KẾT NỐI
// ============================================

connection.Reconnecting += error =>
{
    Console.WriteLine(
        "[SIGNALR] Mat ket noi. Dang ket noi lai...");

    return Task.CompletedTask;
};

// Khi kết nối lại thành công
connection.Reconnected += async connectionId =>
{
    Console.WriteLine(
        "[SIGNALR] Da ket noi lai thanh cong.");

    if (bookingId > 0)
    {
        await connection.InvokeAsync(
            "JoinBooking",
            bookingId,
            token);

        Console.WriteLine(
            $"[SIGNALR] Da tham gia lai nhom " +
            $"booking:{bookingId}");
    }
};

// Khi kết nối bị đóng
connection.Closed += error =>
{
    Console.WriteLine(
        "[SIGNALR] Ket noi da dong.");

    return Task.CompletedTask;
};

try
{
    // ========================================
    // KHỞI ĐỘNG KẾT NỐI SIGNALR
    // ========================================

    using var connectTimeout =
        CancellationTokenSource.CreateLinkedTokenSource(
            token);

    connectTimeout.CancelAfter(
        TimeSpan.FromSeconds(10));

    await connection.StartAsync(
        connectTimeout.Token);

    Console.WriteLine();

    Console.WriteLine(
        "[CONNECTED] Ket noi SignalR thanh cong.");

    // ========================================
    // TỰ ĐỘNG TẠO ĐƠN ĐẶT VÉ
    // ========================================

    if (mode == "new")
    {
        Console.WriteLine(
            "[HTTP] Dang gui yeu cau dat ve...");

        var bookingRequest = new
        {
            eventId = 1,
            customerName = "Lab8",
            quantity = 1
        };

        // Không tự động Retry POST
        // để tránh tạo nhiều đơn đặt vé
        using var response =
            await http.PostAsJsonAsync(
                $"{apiUrl}/api/bookings",
                bookingRequest,
                token);

        Console.WriteLine(
            $"[HTTP] Status Code: " +
            $"{(int)response.StatusCode}");

        var responseBody =
            await response.Content.ReadAsStringAsync(
                token);

        Console.WriteLine(
            $"[HTTP] Response: {responseBody}");

        // Kiểm tra HTTP 202 Accepted
        if (response.StatusCode != HttpStatusCode.Accepted)
        {
            Console.WriteLine(
                "[ERROR] Khong tao duoc don dat ve " +
                "hoac chua xac nhan duoc publish.");

            Console.WriteLine(
                "Kiem tra ma don truoc khi gui lai.");

            Environment.ExitCode = 1;

            return;
        }

        var accepted =
            await response.Content
                .ReadFromJsonAsync<BookingAccepted>(
                    cancellationToken: token);

        if (accepted is null || accepted.Id <= 0)
        {
            Console.WriteLine(
                "[ERROR] Khong doc duoc ma don.");

            Environment.ExitCode = 1;

            return;
        }

        bookingId = accepted.Id;

        Console.WriteLine();

        Console.WriteLine(
            $"[ACCEPTED] Da tao don #{bookingId}");

        Console.WriteLine(
            "[STATUS] Pending");
    }

    // ========================================
    // THAM GIA NHÓM SIGNALR THEO MÃ ĐƠN
    // ========================================

    await connection.InvokeAsync(
        "JoinBooking",
        bookingId,
        token);

    Console.WriteLine(
        $"[SIGNALR] Dang theo doi don #{bookingId}");

    // ========================================
    // BÀI 8 - HTTP FALLBACK
    // Kiểm tra kết quả đã có trước khi nghe
    // ========================================

    var savedResult =
        await ReadNotificationAsync();

    // ========================================
    // BÀI 8 - TIMEOUT CHỜ KẾT QUẢ
    // ========================================

    if (savedResult is null)
    {
        Console.WriteLine(
            $"Dang cho ket qua trong " +
            $"{waitSeconds} giay...");

        var completedTask = await Task.WhenAny(
            completion.Task,
            Task.Delay(
                TimeSpan.FromSeconds(waitSeconds),
                token));

        token.ThrowIfCancellationRequested();

        if (completedTask != completion.Task)
        {
            Console.WriteLine();

            Console.WriteLine(
                "[TIMEOUT] Chua nhan duoc SignalR.");

            Console.WriteLine(
                "[FALLBACK] Dang kiem tra lai bang HTTP...");

            savedResult =
                await ReadNotificationAsync();
        }
    }

    // ========================================
    // HIỂN THỊ KẾT QUẢ
    // ========================================

    if (completion.Task.IsCompletedSuccessfully)
    {
        var result = await completion.Task;

        DisplayResult(result, "SignalR");
    }
    else if (savedResult is not null)
    {
        DisplayResult(savedResult, "HTTP Fallback");
    }
    else
    {
        Console.WriteLine();

        Console.WriteLine(
            "========================================");

        Console.WriteLine(
            "[TIMEOUT] Chua co ket qua dat ve.");

        Console.WriteLine(
            $"Booking ID: {bookingId}");

        Console.WriteLine(
            "Don hang co the van dang cho xu ly.");

        Console.WriteLine(
            "Kiem tra lai tai:");

        Console.WriteLine(
            $"{apiUrl}/api/bookings/{bookingId}");

        Console.WriteLine(
            "========================================");
    }

    await connection.StopAsync(token);
}
catch (OperationCanceledException)
    when (token.IsCancellationRequested)
{
    Console.WriteLine(
        "[SHUTDOWN] Client da dung an toan.");
}
catch (OperationCanceledException)
{
    Console.WriteLine(
        "[TIMEOUT] Qua thoi gian cho ket noi " +
        "hoac phan hoi HTTP.");

    Console.WriteLine(
        "Kiem tra don cu truoc khi dat lai.");

    Environment.ExitCode = 1;
}
catch (HttpRequestException ex)
{
    Console.WriteLine(
        $"[HTTP ERROR] {ex.Message}");

    Console.WriteLine(
        "Kiem tra TicketAPI va NotificationAPI.");

    Environment.ExitCode = 1;
}
catch (Exception ex)
{
    Console.WriteLine(
        $"[ERROR] {ex.Message}");

    Environment.ExitCode = 1;
}

// ============================================
// BÀI 8 - RETRY, BACKOFF VÀ JITTER
// ============================================

async Task<BookingResult?> ReadNotificationAsync()
{
    const int maxRetries = 3;

    for (var attempt = 1; ; attempt++)
    {
        try
        {
            using var response =
                await http.GetAsync(
                    $"{notificationUrl}" +
                    $"/api/notifications/{bookingId}",
                    token);

            // Chưa có kết quả đặt vé
            if (response.StatusCode ==
                HttpStatusCode.NotFound)
            {
                return null;
            }

            response.EnsureSuccessStatusCode();

            return await response.Content
                .ReadFromJsonAsync<BookingResult>(
                    cancellationToken: token);
        }
        catch (Exception ex)
            when (
                attempt <= maxRetries &&
                !token.IsCancellationRequested &&
                (
                    ex is TaskCanceledException ||
                    ex is HttpRequestException httpError &&
                    (
                        httpError.StatusCode is null ||
                        (int)httpError.StatusCode >= 500
                    )
                ))
        {
            // Exponential Backoff
            // Lần 1: 1 giây
            // Lần 2: 2 giây
            // Lần 3: 4 giây

            int backoffMilliseconds =
                1000 * (1 << (attempt - 1));

            // Jitter: độ trễ ngẫu nhiên
            int jitterMilliseconds =
                Random.Shared.Next(0, 250);

            int totalDelay =
                backoffMilliseconds +
                jitterMilliseconds;

            Console.WriteLine(
                $"[RETRY] Lan {attempt}/{maxRetries}");

            Console.WriteLine(
                $"[RETRY] Loi: {ex.Message}");

            Console.WriteLine(
                $"[BACKOFF] Cho {totalDelay} ms.");

            await Task.Delay(totalDelay, token);
        }
    }
}

// ============================================
// HÀM HIỂN THỊ KẾT QUẢ ĐẶT VÉ
// ============================================

static void DisplayResult(
    BookingResult booking,
    string source)
{
    Console.WriteLine();

    Console.WriteLine(
        "========================================");

    Console.WriteLine(
        "KET QUA DAT VE");

    Console.WriteLine(
        "========================================");

    Console.WriteLine(
        $"Nguon: {source}");

    Console.WriteLine(
        $"Booking ID: {booking.BookingId}");

    Console.WriteLine(
        $"Event ID: {booking.EventId}");

    Console.WriteLine(
        $"Message ID: {booking.MessageId}");

    Console.WriteLine(
        $"Trang thai: {booking.Status}");

    Console.WriteLine(
        $"Thong bao: {booking.Message}");

    Console.WriteLine(
        $"Thoi gian: {booking.UpdatedAt}");

    Console.WriteLine(
        "========================================");
}

// ============================================
// DTO NHẬN PHẢN HỒI TỪ TICKET API
// ============================================

record BookingAccepted(int Id);