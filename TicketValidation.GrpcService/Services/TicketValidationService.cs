using EventBooking.Grpc;
using Grpc.Core;

namespace TicketValidation.GrpcService.Services;

public sealed class TicketValidationService : TicketValidator.TicketValidatorBase
{
    public override Task<ValidateBookingReply> ValidateBooking(
        ValidateBookingRequest request,
        ServerCallContext context)
    {
        if (request.Quantity <= 0)
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "So luong ve dat phai lon hon 0."));
        }

        if (request.Quantity > 10)
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "Moi don chi duoc dat toi da 10 ve."));
        }

        if (request.AvailableTickets < request.Quantity)
        {
            throw new RpcException(new Status(
                StatusCode.FailedPrecondition,
                $"Khong du ve (con lai {request.AvailableTickets} ve)."));
        }

        const double ticketUnitPrice = 150000;
        var totalAmount = request.Quantity * ticketUnitPrice;

        return Task.FromResult(new ValidateBookingReply
        {
            IsValid = true,
            TotalAmount = totalAmount,
            ValidationNote = $"Hop le. Tong thanh toan: {totalAmount:N0} VND (Xac thuc boi TicketValidation.GrpcService)."
        });
    }
}