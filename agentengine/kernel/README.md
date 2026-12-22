# Shared kernel — object model

```mermaid
classDiagram
BaseModel <|-- StrictModel
class StrictModel {
    strict = true
    extra = forbid
    frozen = true
}
```

[StrictModel](models.py) is the common Pydantic base for the agent domain models. The kernel does not depend on either business domain.
