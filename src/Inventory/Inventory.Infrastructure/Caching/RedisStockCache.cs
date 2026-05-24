using System.Text.Json;
using Inventory.Application;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly;
using Polly.Registry;
using StackExchange.Redis;

namespace Inventory.Infrastructure.Caching;

public sealed class RedisOptions
{
    public const string SectionName = "Redis";
    public string Configuration { get; set; } = "localhost:6379";
    public int StockCacheSeconds { get; set; } = 60;
}

public sealed class RedisStockCache
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    private readonly IConnectionMultiplexer _redis;
    private readonly RedisOptions _options;
    private readonly ResiliencePipeline _pipeline;
    private readonly ILogger<RedisStockCache> _logger;

    public RedisStockCache(
        IConnectionMultiplexer redis,
        IOptions<RedisOptions> options,
        ResiliencePipelineProvider<string> pipelineProvider,
        ILogger<RedisStockCache> logger)
    {
        _redis = redis;
        _options = options.Value;
        _pipeline = pipelineProvider.GetPipeline("redis-cache");
        _logger = logger;
    }

    public async Task<StockDto?> GetAsync(Guid productId, CancellationToken cancellationToken = default)
    {
        try
        {
            return await _pipeline.ExecuteAsync(async token =>
            {
                var db = _redis.GetDatabase();
                var value = await db.StringGetAsync(CacheKey(productId)).ConfigureAwait(false);
                if (value.IsNullOrEmpty)
                    return null;

                return JsonSerializer.Deserialize<StockDto>(value.ToString(), JsonOptions);
            }, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Redis get failed for product {ProductId}, falling back to database", productId);
            return null;
        }
    }

    public async Task SetAsync(StockDto stock, CancellationToken cancellationToken = default)
    {
        try
        {
            await _pipeline.ExecuteAsync(async token =>
            {
                var db = _redis.GetDatabase();
                var json = JsonSerializer.Serialize(stock, JsonOptions);
                await db.StringSetAsync(
                    CacheKey(stock.ProductId),
                    json,
                    TimeSpan.FromSeconds(_options.StockCacheSeconds)).ConfigureAwait(false);
            }, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Redis set failed for product {ProductId}", stock.ProductId);
        }
    }

    public async Task SetAllAsync(IEnumerable<StockDto> stocks, CancellationToken cancellationToken = default)
    {
        try
        {
            await _pipeline.ExecuteAsync(async token =>
            {
                var db = _redis.GetDatabase();
                var json = JsonSerializer.Serialize(stocks, JsonOptions);
                await db.StringSetAsync(
                    "stock:allstocks",
                    json,
                    TimeSpan.FromSeconds(_options.StockCacheSeconds)).ConfigureAwait(false);
            }, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Redis set all failed");
        }
    }


    public async Task InvalidateAsync(Guid productId, CancellationToken cancellationToken = default)
    {
        try
        {
            var db = _redis.GetDatabase();
            await db.KeyDeleteAsync(CacheKey(productId)).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Redis invalidate failed for product {ProductId}", productId);
        }
    }

    public async Task InvalidateAllStocksAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            var db = _redis.GetDatabase();
            await db.KeyDeleteAsync("stock:allstocks").ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Redis invalidate all stocks failed");
        }
    }

    public async Task<IReadOnlyList<StockDto>> GetAllAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            return await _pipeline.ExecuteAsync(async token =>
            {
                var db = _redis.GetDatabase(); 
                var stocks = new List<StockDto>();
                var value = await db.StringGetAsync("stock:allstocks").ConfigureAwait(false);
                if (!value.IsNullOrEmpty)
                {
                    var stock = JsonSerializer.Deserialize<IReadOnlyList<StockDto>>(value.ToString(), JsonOptions);
                    stocks.AddRange(stock);
                }
                return stocks;
            }, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Redis get all failed, falling back to database");
            return Array.Empty<StockDto>();
        }
    }

    private static string CacheKey(Guid productId) => $"stock:{productId}";
}

public sealed class CachedInventoryService : IInventoryService
{
    private readonly InventoryRepository _repository;
    private readonly RedisStockCache _cache;

    public CachedInventoryService(InventoryRepository repository, RedisStockCache cache)
    {
        _repository = repository;
        _cache = cache;
    }

    public async Task<IReadOnlyList<StockDto>> GetAllStockAsync(CancellationToken cancellationToken = default)
    {
        var cached = await _cache.GetAllAsync(cancellationToken).ConfigureAwait(false);
        if(cached.Any())
            return cached;
        
        var data = await _repository.GetAllStockAsync(cancellationToken).ConfigureAwait(false);
        await _cache.SetAllAsync(data, cancellationToken).ConfigureAwait(false);
        return data;
    }

    public async Task<StockDto?> GetStockAsync(Guid productId, CancellationToken cancellationToken = default)
    {
        var cached = await _cache.GetAsync(productId, cancellationToken).ConfigureAwait(false);
        if (cached is not null)
            return cached;

        var stock = await _repository.GetStockAsync(productId, cancellationToken).ConfigureAwait(false);
        if (stock is not null)
            await _cache.SetAsync(stock, cancellationToken).ConfigureAwait(false);

        return stock;
    }

    public Task<bool> UpdateStockAsync(Guid productId, int availableQuantity, CancellationToken cancellationToken = default) =>
        _repository.UpdateStockAsync(productId, availableQuantity, cancellationToken);
}
