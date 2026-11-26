using System.Net.Http.Json;
using Microsoft.AspNetCore.SignalR.Client;

var apiUrl = "http://localhost:5053";
using var http = new HttpClient { BaseAddress = new Uri(apiUrl) };

// 1. Kết nối tới SignalR Hub trên TicketAPI
await using var connection = new HubConnectionBuilder()
    .WithUrl($"{apiUrl}/hubs/bookings")
    .WithAutomaticReconnect()
    .Build();

var completionSource = new TaskCompletionSource();

// Lắng nghe sự kiện BookingStatusChanged từ Server đẩy về
connection.On<BookingStatusNotification>("BookingStatusChanged", data =>
{
    Console.WriteLine($"\n[SIGNALR THỜI GIAN THỰC] Đơn đặt vé #{data.BookingId}");
    Console.WriteLine($"  -> Trạng thái mới: {data.Status}");
    Console.WriteLine($"  -> Thông báo: {data.Message}");

    if (data.Status is "Confirmed" or "Rejected")
    {
        completionSource.TrySetResult();
    }
});

await connection.StartAsync();
Console.WriteLine("1. Đã kết nối SignalR Hub thành công!\n");

// 2. Lấy danh sách sự kiện hiện có
var events = await http.GetFromJsonAsync<List<EventDto>>("/api/events");
Console.WriteLine("2. Danh sách sự kiện:");
foreach (var e in events ?? [])
{
    Console.WriteLine($"   - ID: {e.Id} | {e.Name} | Vé còn lại: {e.AvailableTickets}");
}

if (events is null || events.Count == 0)
{
    Console.WriteLine("Chưa có dữ liệu sự kiện trong Database!");
    return;
}

var firstEventId = events[0].Id;

// 3. Gửi yêu cầu đặt 1 vé qua REST API
Console.WriteLine($"\n3. Đang gửi yêu cầu đặt 1 vé cho sự kiện ID = {firstEventId}...");
var request = new { EventId = firstEventId, CustomerName = "Nguyen Van A", Quantity = 1 };
var response = await http.PostAsJsonAsync("/api/bookings", request);
response.EnsureSuccessStatusCode();

var createdBooking = await response.Content.ReadFromJsonAsync<BookingDto>();
Console.WriteLine($"   -> Đã tạo đơn #{createdBooking?.Id} | Trạng thái ban đầu: {createdBooking?.Status}");

// 4. Đăng ký theo dõi đơn đặt vé này qua SignalR
if (createdBooking is not null)
{
    await connection.InvokeAsync("WatchBooking", createdBooking.Id);
    Console.WriteLine("4. Đang chờ BookingWorker xử lý qua RabbitMQ và đẩy kết quả qua SignalR...");

    await Task.WhenAny(completionSource.Task, Task.Delay(TimeSpan.FromSeconds(15)));
}

record EventDto(int Id, string Name, int AvailableTickets);
record BookingDto(int Id, int EventId, string CustomerName, int Quantity, string Status);
record BookingStatusNotification(int BookingId, int EventId, string Status, string Message, DateTime UpdatedAt);