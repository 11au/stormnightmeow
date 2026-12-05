After a very successful trial run of Warchest in 2027, ms exec Eugene Lee Briones has decided to expand Warchest and DevSoc suite to go band for band with big giants. Such as SAP.

You are the current pod leader on Money Module, and you see that this will mean that Money Module will need some new features and will need to support a LOT more traffic.

The Financial Pod of Warchest has promised you the API contract that you will need. But as with all things in DevSoc it is severely delayed and will come through at 1930. (Hint it might be worthwhile to use some time to analyse your existing codebase as well as architect potential repo layer + service layers before seeing the handler contract). Roughly the main concern is that Money Module does not support the tracking of banking information and it does not support having multiple societies. Be warned, the tracking of banking information may have legal restrictions, and if you break these then you will be disqualified.

Due to this shift, DevSoc has decided to stop self-hosting and go to public cloud … but platforms is also broke, so they can only afford to give ur team a very small VM for this. Platforms has left you instructions on how to deploy to cloud correctly, and if you follow these incorrectly, it will also be an instant DQ.

RULES:
Three teams
Each team will be given an “Standard_F2als_v6“ Azure VM:
(2 vCPU, 4 GB RAM)
You may use AI, but AI code HAS TO BE PRODUCTION LEVEL
If you use a monolith, you will be ineligible for supper
If I think ur AI code is shit, it’s an instant DQ
There are a couple of categories to win:
Best App:
+ Points for app survival time
+ Points for Cleanest Architecture 
+ Points for Cleanest Codebase
+ Points for meeting any of the secret rules
Two hidden categories to win
You may not use AI to suggest ideas for latency skips
You may modify ANY code you have access:
You must persist your data
App must still be dockerised by the command
Note the code will be run as is
