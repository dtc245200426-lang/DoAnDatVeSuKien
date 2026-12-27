
using System.Net.Http.Json;
using Microsoft.AspNetCore.SignalR.Client;

// ============================================
// BÀI 7.3 - SIGNALR REALTIME CLIENT
// Đề tài 03: Hệ thống đặt vé sự kiện phân tán
// ============================================

Console.WriteLine("====================================");
Console.WriteLine("HE THONG DAT VE SU KIEN");
Console.WriteLine("BAI 7.3 - REALTIME NOTIFICATION");
Console.WriteLine("====================================");

// Nhập mã đơn đặt vé cần theo dõi
Console.Write("Nhap Booking ID: ");

if (!int.TryParse(Console.ReadLine(), out var bookingId)
    || bookingId <= 0)
{
    Console.WriteLine("Booking ID khong hop le.");
    return;
}

// Tạo kết nối SignalR
await using var connection = new HubConnectionBuilder()
    .WithUrl("http://localhost:5300/hubs/bookings")
    .Build();

// Chờ kết quả đặt vé
var completion =
    new TaskCompletionSource<(BookingResult Result, string Source)>(
        TaskCreationOptions.RunContinuationsAsynchronously);

// Đăng ký nhận thông báo từ SignalR
connection.On<BookingResult>(
    "BookingCompleted",
    result =>
    {
        if (result.BookingId == bookingId)
        {
            completion.TrySetResult((result, "SignalR"));
        }
    });

// Kết nối Notification API
await connection.StartAsync();

Console.WriteLine("[CONNECTED] Da ket noi SignalR.");

// Tham gia nhóm theo mã đơn đặt vé
await connection.InvokeAsync(
    "JoinBooking",
    bookingId);

Console.WriteLine($"Dang theo doi don hang #{bookingId}");

// Kiểm tra kết quả đã có trước khi kết nối
using var http = new HttpClient();

using var response = await http.GetAsync(
    $"http://localhost:5300/api/notifications/{bookingId}");

if (response.IsSuccessStatusCode)
{
    var savedResult =
        await response.Content.ReadFromJsonAsync<BookingResult>();

    if (savedResult is not null)
    {
        completion.TrySetResult((savedResult, "HTTP"));
    }
}

Console.WriteLine("Dang cho ket qua dat ve...");
Console.WriteLine("Nhan Ctrl+C de dung.");

// Chờ nhận kết quả
var notification = await completion.Task;

var booking = notification.Result;

Console.WriteLine();
Console.WriteLine("====================================");
Console.WriteLine("KET QUA DAT VE");
Console.WriteLine($"Nguon: {notification.Source}");
Console.WriteLine($"Booking ID: {booking.BookingId}");
Console.WriteLine($"Event ID: {booking.EventId}");
Console.WriteLine($"Trang thai: {booking.Status}");
Console.WriteLine($"Thong bao: {booking.Message}");
Console.WriteLine($"Thoi gian: {booking.UpdatedAt}");
Console.WriteLine("====================================");

await connection.StopAsync();
