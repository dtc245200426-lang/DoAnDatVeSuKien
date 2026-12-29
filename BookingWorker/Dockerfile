# ============================================
# BAI 8 - DOCKERFILE BOOKING WORKER
# Multi-stage Build - .NET 10
# ============================================

# Giai doan 1: Build
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build

WORKDIR /src

COPY . .

RUN dotnet restore "BookingWorker/BookingWorker.csproj"

RUN dotnet publish "BookingWorker/BookingWorker.csproj" \
    -c Release \
    -o /out \
    --no-restore \
    --no-self-contained

# Giai doan 2: Runtime
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime

WORKDIR /app

COPY --from=build /out .

# Thoi gian xu ly mac dinh
ENV Worker__DelaySeconds=2

USER app

ENTRYPOINT ["dotnet", "BookingWorker.dll"]