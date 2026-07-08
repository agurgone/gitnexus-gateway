# gitnexus-gateway
REST API connector between GitNexus and ChatGPT actions


                ChatGPT Action
                       │
                  HTTPS (REST)
                       │
                       ▼
            FastAPI Gateway (app.py)
                       │
            Translates REST → MCP
                       │
                       ▼
             GitNexus MCP Server
                       │
                       ▼
         Knowledge Graph / Code Index
