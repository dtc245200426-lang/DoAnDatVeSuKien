using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR.Client;

var baseUrl = "http://localhost:5053";
using var http = new HttpClient { BaseAddress = new Uri(baseUrl) };

// =========================================================
// BƯỚC 1: KẾT NỐI SIGNALR HUB (BÀI 3)
// =========================================================
var hubConnection = new HubConnectionBuilder()
    .WithUrl($"{baseUrl}/hubs/bookings")
    .WithAutomaticReconnect()
    .Build();

var statusReceivedTcs = new TaskCompletionSource<bool>();

hubConnection.On<BookingStatusNotification>("BookingStatusChanged", notification =>
{
    Console.WriteLine();
    Console.WriteLine($"[SIGNALR THỜI GIAN THỰC] Đơn đặt vé #{notification.BookingId}");
    Console.WriteLine($"  -> Trạng thái mới: {notification.Status}");
    Console.WriteLine($"  -> Thông báo: {notification.Message}");
    statusReceivedTcs.TrySetResult(true);
});

await hubConnection.StartAsync();
Console.WriteLine("1. Đã kết nối SignalR Hub thành công!");

// =========================================================
// BƯỚC 2: TRUY VẤN DANH SÁCH SỰ KIỆN QUA GRAPHQL (BÀI 4)
// =========================================================
Console.WriteLine("\n2. Kiểm thử truy vấn GraphQL (/graphql):");

// Ca 1: Truy vấn rút gọn (chỉ lấy id, name, availableTickets - tránh over-fetching)
var compactQuery = """
query {
  events {
    id
    name
    availableTickets
  }
}
""";
await SendGraphqlQueryAsync(http, "Truy vấn rút gọn (chỉ lấy id, name, availableTickets)", compactQuery);

// Ca 2: Truy vấn đầy đủ tất cả các trường
var fullQuery = """
query {
  events {
    id
    name
    eventDate
    totalTickets
    availableTickets
  }
}
""";
await SendGraphqlQueryAsync(http, "Truy vấn đầy đủ tất cả các trường", fullQuery);

// Ca 3: Truy vấn lỗi (yêu cầu trường ticketPrice không có trong danh sách hỗ trợ)
var invalidQuery = """
query {
  events {
    id
    ticketPrice
  }
}
""";
await SendGraphqlQueryAsync(http, "Truy vấn lỗi (trường không hỗ trợ ticketPrice)", invalidQuery);

// =========================================================
// BƯỚC 3: GỬI YÊU CẦU ĐẶT VÉ QUA REST API & CHỜ KẾT QUẢ (BÀI 2 & 3)
// =========================================================
Console.WriteLine("\n3. Đang gửi yêu cầu đặt 1 vé cho sự kiện ID = 1...");
var bookingRequest = new BookingRequest(EventId: 1, CustomerName: "Nguyen Van A", Quantity: 1);
var postResponse = await http.PostAsJsonAsync("/api/bookings", bookingRequest);
postResponse.EnsureSuccessStatusCode();

var createdBooking = await postResponse.Content.ReadFromJsonAsync<BookingDto>();
if (createdBooking is not null)
{
    Console.WriteLine($"  -> Đã tạo đơn #{createdBooking.Id} | Trạng thái ban đầu: {createdBooking.Status}");

    // Đăng ký vào nhóm theo dõi riêng cho đơn đặt vé này trên SignalR
    await hubConnection.InvokeAsync("WatchBooking", createdBooking.Id);

    Console.WriteLine("4. Đang chờ BookingWorker xử lý qua RabbitMQ và đẩy kết quả qua SignalR...");
    await Task.WhenAny(statusReceivedTcs.Task, Task.Delay(TimeSpan.FromSeconds(10)));
}

await hubConnection.StopAsync();

// =========================================================
// CÁC HÀM HỖ TRỢ VÀ RECORD DTO
// =========================================================
static async Task SendGraphqlQueryAsync(HttpClient http, string title, string query)
{
    Console.WriteLine();
    Console.WriteLine($"  [{title}]");
    var response = await http.PostAsJsonAsync("/graphql", new GraphqlRequest(query));
    var body = await response.Content.ReadFromJsonAsync<GraphqlResponse>();

    if (!response.IsSuccessStatusCode)
    {
        Console.WriteLine($"  Loi {(int)response.StatusCode}: {string.Join(", ", body?.Errors ?? [])}");
        return;
    }

    var formattedJson = JsonSerializer.Serialize(
        body?.Data,
        new JsonSerializerOptions { WriteIndented = true });
    Console.WriteLine(formattedJson);
}

record GraphqlRequest(string Query);
record GraphqlResponse(JsonElement? Data, string[]? Errors);

record BookingRequest(int EventId, string CustomerName, int Quantity);
record BookingDto(int Id, int EventId, string CustomerName, int Quantity, string Status);
record BookingStatusNotification(int BookingId, int EventId, string Status, string Message, DateTime UpdatedAt);