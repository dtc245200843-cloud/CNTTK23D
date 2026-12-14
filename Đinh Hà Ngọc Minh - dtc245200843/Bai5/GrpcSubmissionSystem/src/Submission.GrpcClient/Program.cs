using System.Text;
using System.Text.Json;
using EduSubmit.Grpc;
using Grpc.Net.Client;

var gradingUrl = args.Length > 0 ? args[0] : "http://localhost:5101";
var answer = "gRPC dung hop dong .proto de tao client stub va server stub.";

using var channel = GrpcChannel.ForAddress(gradingUrl);
var grading = new GradingService.GradingServiceClient(channel);

var req = new GradeSubmissionRequest
{
    SubmissionId = 1001, AssignmentId = 1, StudentId = "SV001", AnswerText = answer
};
var reply = await grading.GradeSubmissionAsync(req);
Console.WriteLine($"Diem: {reply.Score} | {reply.Feedback} | {reply.Grader}");

var pb = req.CalculateSize() + 5;
var js = Encoding.UTF8.GetByteCount(JsonSerializer.Serialize(new
{
    submissionId = 1001, assignmentId = 1, studentId = "SV001", answerText = answer
}));
Console.WriteLine($"Yeu cau: JSON {js} | Protobuf {pb}");
