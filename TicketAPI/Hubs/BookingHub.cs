using Microsoft.AspNetCore.SignalR;

namespace TicketAPI.Hubs;

public sealed class BookingHub : Hub
{
    // Client gọi hàm này để đăng ký theo dõi riêng đơn đặt vé có mã bookingId
    public Task WatchBooking(int bookingId)
    {
        return Groups.AddToGroupAsync(Context.ConnectionId, $"booking:{bookingId}");
    }
}