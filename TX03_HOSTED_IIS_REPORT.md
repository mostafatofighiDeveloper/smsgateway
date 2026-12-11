# TX03 hosted IIS development test

`dotnet run --project tests/Manual/Tx03Hosted -c Release` passed on IIS port 5191 and development `SmsGatewayDB`. The isolated four-part fixture had a future due part, an already expired part, an ambiguous attempt and a far-future part. The worker stayed idle before the first due time. It then produced exactly one accepted durable TX06 result and one IIS `/submit` request. The test killed the real child process after that commit, started a new child, and observed no additional IIS request or attempt. The other three parts remained ineligible. No real SMS was sent.

`dotnet build SmsGateway.slnx -c Release --no-restore`: zero warnings/errors. `dotnet test SmsGateway.slnx -c Release --no-build`: 15 passed. This proves single-machine IIS/SQL recovery after TX06 commit; it does not prove a cut during provider send or multi-host throughput. The SQL fixture is synthetic and retained for audit.
