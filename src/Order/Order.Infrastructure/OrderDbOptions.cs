namespace Order.Infrastructure;

public sealed class OrderDbOptions
{
    public const string SectionName = "ConnectionStrings";
    public string OrderDb { get; set; } = string.Empty;
}
