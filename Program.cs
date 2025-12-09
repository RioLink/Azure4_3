using Azure.Storage.Queues;
using Azure.Storage.Queues.Models;
using System;
using System.Text.Json;
using System.Threading.Tasks;

class Program
{
    private const string connectionString = "YOUR_STORAGE_CONNECTION_STRING";

    private static QueueClient mainQueue = new QueueClient(connectionString, "main-tasks");
    private static QueueClient deadQueue = new QueueClient(connectionString, "dead-tasks");

    static async Task Main()
    {
        await mainQueue.CreateIfNotExistsAsync();
        await deadQueue.CreateIfNotExistsAsync();

        Console.WriteLine("=== Dead-letter Queue Demo ===");

        _ = Task.Run(ProcessTasks);

        while (true)
        {
            Console.Write("Введіть задачу: ");
            string text = Console.ReadLine();

            await AddTask(text);

            Console.WriteLine("Задачу додано!\n");
        }
    }

    private static async Task AddTask(string task)
    {
        var message = new TaskMessage
        {
            task = task,
            attempt = 0
        };

        string json = JsonSerializer.Serialize(message);

        await mainQueue.SendMessageAsync(
            json,
            timeToLive: TimeSpan.FromDays(1)
        );
    }

    private static async Task ProcessTasks()
    {
        Random rnd = new Random();

        while (true)
        {
            QueueMessage msg = (await mainQueue.ReceiveMessageAsync(TimeSpan.FromSeconds(5))).Value;

            if (msg == null)
            {
                await Task.Delay(1000);
                continue;
            }

            var taskObj = JsonSerializer.Deserialize<TaskMessage>(msg.MessageText);
            taskObj.attempt++;

            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine($"\nОтримано: {taskObj.task}, спроба №{taskObj.attempt}");
            Console.ResetColor();

            bool isError = rnd.Next(0, 2) == 0;

            if (isError)
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine("❌ Помилка обробки!");
                Console.ResetColor();

                if (taskObj.attempt < 3)
                {
                    string updatedJson = JsonSerializer.Serialize(taskObj);

                    await mainQueue.UpdateMessageAsync(
                        msg.MessageId,
                        msg.PopReceipt,
                        updatedJson,
                        visibilityTimeout: TimeSpan.FromSeconds(5)
                    );

                    Console.WriteLine("↺ Повернено у main-tasks для повторної спроби.");
                }
                else
                {
                    string deadJson = JsonSerializer.Serialize(taskObj);
                    await deadQueue.SendMessageAsync(deadJson);

                    await mainQueue.DeleteMessageAsync(msg.MessageId, msg.PopReceipt);

                    Console.ForegroundColor = ConsoleColor.Magenta;
                    Console.WriteLine("☠ Переміщено у DEAD-TASKS (досягнуто 3 спроби).");
                    Console.ResetColor();
                }
            }
            else
            {
                Console.ForegroundColor = ConsoleColor.Green;
                Console.WriteLine("✔ Успішно оброблено!");
                Console.ResetColor();

                await mainQueue.DeleteMessageAsync(msg.MessageId, msg.PopReceipt);
            }

            await Task.Delay(1000);
        }
    }

    public class TaskMessage
    {
        public string task { get; set; }
        public int attempt { get; set; }
    }
}
