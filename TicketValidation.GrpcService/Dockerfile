# ============================================
# BAI 8 - DOCKERFILE GRPC SERVICE
# Multi-stage Build - .NET 10
# ============================================

# Giai doan 1: Build
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build

WORKDIR /src

COPY . .

RUN dotnet restore "TicketValidation.GrpcService/TicketValidation.GrpcService.csproj"

RUN dotnet publish "TicketValidation.GrpcService/TicketValidation.GrpcService.csproj" \
    -c Release \
    -o /out \
    --no-restore \
    --no-self-contained

# Giai doan 2: Runtime
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime

WORKDIR /app

COPY --from=build /out .

# Cho phep container khac ket noi gRPC
ENV Grpc__ListenAll=true

# Cong gRPC HTTP/2
EXPOSE 5101

USER app

ENTRYPOINT ["dotnet", "TicketValidation.GrpcService.dll"]