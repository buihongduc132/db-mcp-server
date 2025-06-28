This is your guidelines. 

# Testing tools
Using the tools in this document:
    https://github.com/modelcontextprotocol/inspector
You can read and save the document down in this repo for later quick retrieval

# Upon completing task, `make build` and run:
Example of a test <test_example>
`npx @modelcontextprotocol/inspector --cli ./start-mcp.sh --method tools/list > inspector/list.json`:
    This should returns all tools that we are expecting to see


Inspect the files in there yourself to see if it's match the implementation

Below are your task

------

Problem:
    When using tool to list the db. We don't having any extra information in the db itself. 

Approach:
    Make the user input the description along side with the other configs in `connections` in config.json
    Make this option optional. 