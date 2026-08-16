using Confluent.Kafka;
using Microsoft.Extensions.Options;
using NotificationService.Data;
using NotificationService.Kafka;
using NotificationService.Kafka.Consumer;
using NotificationService.Kafka.Producer;
using NotificationService.Kafka.Services;
using NotificationService.SvcProviders;
using NotificationService.SvcProviders.Email;
using NotificationService.SvcProviders.Sms;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.Configure<KafkaSettings>(
    builder.Configuration.GetSection(KafkaSettings.SectionName));

var kafkaSettings = builder.Configuration.GetSection(KafkaSettings.SectionName)
    .Get<KafkaSettings>() ?? new KafkaSettings();

builder.Services.AddSingleton<IProducer<string, string>>(_ =>
    new ProducerBuilder<string, string>(new ProducerConfig
    {
        BootstrapServers = kafkaSettings.BootstrapServers,
        Acks = Acks.All
    }).Build());

builder.Services.AddSingleton<IConsumer<string, string>>(_ =>
    new ConsumerBuilder<string, string>(new ConsumerConfig
    {
        BootstrapServers = kafkaSettings.BootstrapServers,
        GroupId = kafkaSettings.GroupId,
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = true
    }).Build());
builder.Services.AddSingleton<IKafkaNotificationEventPublisher, KafkaNotificationEventPublisher>();
builder.Services.AddSingleton<IPendingNotificationKafkaConsumer>(sp =>
{
    var settings = sp.GetRequiredService<IOptions<KafkaSettings>>().Value;
    var pendingConsumer = new ConsumerBuilder<string, string>(new ConsumerConfig
    {
        BootstrapServers = settings.BootstrapServers,
        GroupId = "notification-pending-service",
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = true
    }).Build();
    return new PendingNotificationKafkaConsumer(
        pendingConsumer,
        sp.GetRequiredService<IServiceScopeFactory>(),
        sp.GetRequiredService<IOptions<KafkaSettings>>(),
        sp.GetRequiredService<ILogger<PendingNotificationKafkaConsumer>>());
});
builder.Services.AddHostedService<PendingNotificationKafkaConsumerService>();

builder.Services.AddSingleton<INotificationStatusKafkaConsumer>(sp =>
{
    var settings = sp.GetRequiredService<IOptions<KafkaSettings>>().Value;
    var statusConsumer = new ConsumerBuilder<string, string>(new ConsumerConfig
    {
        BootstrapServers = settings.BootstrapServers,
        GroupId = "notification-status-service",
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = true
    }).Build();
    return new NotificationStatusKafkaConsumer(
        statusConsumer,
        sp.GetRequiredService<IServiceScopeFactory>(),
        sp.GetRequiredService<IOptions<KafkaSettings>>(),
        sp.GetRequiredService<ILogger<NotificationStatusKafkaConsumer>>());
});
builder.Services.AddHostedService<NotificationStatusKafkaConsumerService>();

builder.Services.AddHostedService<KafkaTopicInitializer>();
builder.Services.AddSingleton<INotificationSvcKafkaProducer, NotificationSvcKafkaProducer>();
builder.Services.AddSingleton<INotificationSvcKafkaConsumer, NotificationSvcKafkaConsumer>();
builder.Services.AddHostedService<NotificationSvcKafkaConsumerService>();
builder.Services.AddScoped<IRepository, Repository>();
builder.Services.AddTransient<IEmailSender>(sp =>
{
    var apiKey = sp.GetRequiredService<IConfiguration>()["SendGrid:ApiKey"]
        ?? throw new InvalidOperationException("SendGrid:ApiKey is missing.");
    return new EmailSender(apiKey);
});
builder.Services.AddSingleton<IEmailProvider, SendGridProvider>();
builder.Services.AddSingleton<ISmsProvider, TwilioSmsProvider>();
builder.Services.AddSingleton<INotificationHandler, EmailNotificationHandler>();
builder.Services.AddSingleton<INotificationHandler, SmsNotificationHandler>();



var app = builder.Build();

await PostgresSchemaInitializer.EnsureTableExistsAsync(app.Configuration, app.Logger);

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseHttpsRedirection();
app.UseAuthorization();
app.MapControllers();
app.Run();
