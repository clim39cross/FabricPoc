# Dataflows JSON Structure Documentation

## Document Metadata
- **Document Type**: ClicData Dataflow Definition
- **Version**: 2025.1.192.0 (based on _AppVersion in properties)
- **Last Updated**: August 2025
- **Purpose**: Comprehensive documentation of dataflow JSON structure for ETL processes in ClicData

---

## Top-Level Structure

The dataflow JSON file contains the following top-level keys:

```json
{
  "Annotations": [],      // Visual annotations for the dataflow diagram
  "Description": "",      // Dataflow description
  "FolderRecId": 0,      // Folder record ID
  "ModifiedDate": "",    // ISO timestamp of last modification
  "Name": "",            // Dataflow name
  "Nodes": [],           // Array of transformation nodes
  "RecId": 0,            // Dataflow record ID
  "Tags": "",            // Tags for categorization
  "Version": 0           // Dataflow version number
}
```

---

## Node Types and Their Properties

### Core Node Types

#### 1. Table Input Nodes
```json
{
  "Code": "table-input",
  "Name": "Source Table Name",
  "Id": "unique-guid",
  "Sequence": 1,
  "Description": "",
  "Error": null,
  "Properties": {
    "__type": "DataFlowNodeTableInputProperties:#Infinis.DataFlows",
    "_AppVersion": "2025.1.192.0",
    "_PatchVersion": 0,
    "Enabled": true,
    "Left": 100,
    "Top": 200,
    "OutputColumns": [
      {
        "InternalType": "datatype",
        "Name": "Field Name"
      }
    ],
    "DataCloneName": "Source Table Reference Name (USED FOR DOCUMENTATION)",
    "DataCloneRecId": 123456,
    "ProcessMode": "rebuild|incremental"
  }
}
```

**IMPORTANT NOTE**: For documentation generation, the table name is extracted from `Properties.DataCloneName` (not from the top-level `Name` field). The table ID is extracted from `Properties.DataCloneRecId`. These fields are required for all table-input nodes.

#### 2. Calculated Columns Nodes
```json
{
  "Code": "calculated-columns",
  "Properties": {
    "CalculatedColumns": [
      {
        "Expression": "SQL/ClicData Expression",
        "InternalType": "datatype",
        "Name": "New Field Name"
      }
    ],
    "Sources": [
      {
        "Id": "source-node-guid",
        "SourceSide": "right",
        "TargetSide": "left"
      }
    ]
  }
}
```

#### 3. Group Rows (Aggregation) Nodes
```json
{
  "Code": "group-rows",
  "Properties": {
    "GroupByColumns": [
      {"Name": "Field to Group By"}
    ],
    "GroupedValues": [
      {
        "Aggregation": "sum|count|distinct_count|avg|min|max",
        "Alias": "Output Field Name",
        "Name": "Source Field Name"
      }
    ],
    "Sources": []
  }
}
```

#### 4. Lookup Columns Nodes
```json
{
  "Code": "lookup-columns",
  "Properties": {
    "LookupColumns": [
      {
        "Name": "Field to Add from Lookup",
        "Alias": "Output Name"
      }
    ],
    "Sources": []
  }
}
```

#### 5. Filter Nodes
```json
{
  "Code": "filter-simple",
  "Properties": {
    "FilterExpression": "Condition Expression",
    "Sources": []
  }
}
```

#### 6. Table Output Nodes
```json
{
  "Code": "table-output",
  "Name": "Output Table Name",
  "Properties": {
    "OutputColumns": [
      {
        "InternalType": "datatype",
        "Name": "Field Name"
      }
    ],
    "DataCloneName": "Target Table Reference Name (USED FOR DOCUMENTATION)",
    "DataCloneRecId": 123456,
    "ProcessMode": "rebuild|incremental",
    "SelectedColumns": [
      {
        "InternalType": "datatype",
        "OutputName": "Output Field Name",
        "SourceName": "Source Field Name"
      }
    ],
    "Sources": []
  }
}
```

**IMPORTANT NOTE**: For documentation generation, the table name is extracted from `Properties.DataCloneName` (not from the top-level `Name` field). The table ID is extracted from `Properties.DataCloneRecId`. These fields are required for all table-output nodes.

### Advanced Node Types

#### 7. Column Selector Nodes
```json
{
  "Code": "column-selector",
  "Properties": {
    "OutputColumns": [
      {
        "InternalType": "datatype",
        "Name": "Field Name"
      }
    ],
    "RenamedColumns": [
      {
        "Alias": "New Field Name",
        "Name": "Original Field Name"
      }
    ],
    "SortedColumnNames": ["Field1", "Field2"],
    "UnselectedColumnNames": ["ExcludedField1", "ExcludedField2"],
    "Sources": []
  }
}
```

#### 8. Join Tables Nodes
```json
{
  "Code": "join-tables",
  "Properties": {
    "JoinType": "inner|left|right|full",
    "Conditions": [
      {
        "Comparator": "equals",
        "LogicalOperator": "and|or",
        "Parts": [
          {
            "Source": "left-source-guid",
            "ValueType": "column",
            "Values": ["LeftTableField"]
          },
          {
            "Source": "right-source-guid",
            "ValueType": "column",
            "Values": ["RightTableField"]
          }
        ]
      }
    ],
    "OutputColumns": [],
    "Sources": [
      {
        "Id": "left-table-node-guid",
        "SourceSide": "right",
        "TargetSide": "left"
      },
      {
        "Id": "right-table-node-guid",
        "SourceSide": "right",
        "TargetSide": "right"
      }
    ]
  }
}
```

#### 9. Transform Data Nodes
```json
{
  "Code": "transform-data",
  "Properties": {
    "TransformedColumns": [
      {
        "Expression": "SQL Expression (e.g., LEFT(SUBSTRING([Field], 1, 10), 5))",
        "InternalType": "datatype",
        "Name": "Transformed Field Name"
      }
    ],
    "OutputColumns": [],
    "Sources": []
  }
}
```

#### 10. Find & Replace Nodes
```json
{
  "Code": "find-replace",
  "Properties": {
    "ColumnName": "Target Column",
    "Replacements": [
      {
        "Comparator": "none|equals|contains",
        "Find": "Text to Find",
        "ReplaceMode": "all|first|last",
        "ReplaceWith": "Replacement Text",
        "ValueType": "value",
        "Values": []
      }
    ],
    "OutputColumns": [],
    "Sources": []
  }
}
```

#### 11. Fix Data Nodes
```json
{
  "Code": "fix-data",
  "Properties": {
    "ColumnName": "Column to Fix",
    "Fix": {
      "__type": "DataFlowFixDataActionNumeric:#Infinis.DataFlows",
      "BiggerSetTo": null,          // Replace values bigger than threshold
      "BiggerSetToValue": null,      // Replacement value for bigger values
      "LowerSetTo": null,            // Replace values lower than threshold
      "LowerSetToValue": null,       // Replacement value for lower values
      "SetInvalidEmptyValuesTo": 0,  // Default value for null/empty
      "ValuesBiggerThan": null,      // Upper threshold
      "ValuesLowerThan": null        // Lower threshold
    },
    "OutputColumns": [],
    "Sources": []
  }
}
```

#### 12. Standardize Data Nodes
```json
{
  "Code": "standardize-data",
  "Properties": {
    "ColumnName": "Column to Standardize",
    "Rules": [
      {
        "Condition": "isempty|isnull|equals|contains",
        "Pattern": "Pattern to Match (optional)",
        "ReplaceWith": "Standardized Value"
      }
    ],
    "OutputColumns": [],
    "Sources": []
  }
}
```

---

## Node Connection Structure

Nodes connect to each other through the `Sources` property within their `Properties` object:

```json
{
  "Sources": [
    {
      "Id": "source-node-guid",      // GUID of the source node
      "SourceSide": "right",          // Connection point on source node
      "TargetSide": "left"            // Connection point on target node
    }
  ]
}
```

### Connection Rules:
- **Single Source**: Most transformation nodes have one source
- **Multiple Sources**: Join nodes have two sources (left and right tables)
- **No Sources**: Table input nodes have no sources (they are data origins)
- **Connection Sides**: Typically "right" to "left" for linear flow

---

## Annotations Structure

Annotations provide visual elements in the dataflow designer:

### Label Annotation
```json
{
  "Code": "label",
  "Id": "unique-guid",
  "Properties": {
    "__type": "DataFlowAnnotationLabelProperties:#Infinis.DataFlows",
    "IsLocked": false,
    "Left": -340,           // X position
    "Top": 1173,            // Y position
    "Width": 238,
    "Height": 85,
    "Text": "Label Text",
    "Background": {
      "Color": "rgba(255, 0, 0, 0)"
    },
    "Border": {
      "Color": "rgba(255, 0, 0, 1)",
      "Enabled": true
    },
    "Font": {
      "Background": {"Color": "#E9E9E9"},
      "Color": "#3F3F3F"
    },
    "Shadow": {
      "Color": "#E9E9E9",
      "Enabled": false,
      "Radius": 4
    }
  }
}
```

### Background Panel Annotation
```json
{
  "Code": "background-panel",
  "Id": "unique-guid",
  "Properties": {
    "__type": "DataFlowAnnotationBackgroundPanelProperties:#Infinis.DataFlows",
    "IsLocked": true,
    "Left": -102,
    "Top": -374,
    "Width": 1156,
    "Height": 255,
    "Text": "Panel Title",
    "Background": {
      "Color": "rgba(238, 238, 238, 1)"
    },
    "Border": {
      "Color": "rgba(243, 15, 37, 1)",
      "Enabled": true
    },
    "Font": {
      "Background": {"Color": "#E9E9E9"},
      "Color": "#3F3F3F"
    },
    "Shadow": {
      "Color": "rgba(237, 66, 55, 0.39)",
      "Enabled": false,
      "Radius": 4
    }
  }
}
```

---

## Common Data Types in ClicData

- `textsimple(n)` - Simple text with max length n
- `text(n)` - Text with max length n
- `int64` - 64-bit integer
- `double` - Floating point number
- `decimalstrict(p,s)` - Decimal with precision p and scale s
- `datetime` - Date and time value
- `boolean` - True/False value

---

## Node Properties Common Fields

All nodes share these common properties:

```json
{
  "Code": "node-type",           // Node type identifier
  "Id": "guid",                   // Unique node identifier
  "Name": "Node Display Name",   // User-friendly name
  "Description": "",              // Optional description
  "Sequence": 1,                  // Execution order
  "Error": null,                  // Error state
  "Properties": {
    "__type": "DataFlowNode[Type]Properties:#Infinis.DataFlows",
    "_AppVersion": "2025.1.192.0",
    "_PatchVersion": 0,
    "Enabled": true,            // Whether node is active
    "Left": 100,                // X position in designer
    "Top": 200,                 // Y position in designer
    "OutputColumns": [],        // Output schema
    "Sources": []               // Input connections
  }
}
```

---

## Process Modes

Nodes can operate in different processing modes:

- **`rebuild`** - Complete data refresh, replaces all existing data
- **`incremental`** - Appends new data to existing dataset
- **`merge`** - Updates existing records and adds new ones
- **`delta`** - Only processes changes since last run

---

## Aggregation Functions

Available aggregation functions in group-rows nodes:

- `sum` - Sum of values
- `count` - Count of non-null values
- `distinct_count` - Count of unique values
- `avg` - Average value
- `min` - Minimum value
- `max` - Maximum value
- `first` - First value in group
- `last` - Last value in group
- `stddev` - Standard deviation
- `variance` - Statistical variance

---

## Join Types

Join-tables nodes support these join types:

- **`inner`** - Returns only matching records from both tables
- **`left`** - Returns all records from left table, matching from right
- **`right`** - Returns all records from right table, matching from left
- **`full`** - Returns all records from both tables

---

## Comparator Types

Used in conditions and filters:

- **`equals`** - Exact match
- **`not_equals`** - Not equal to
- **`contains`** - Contains substring
- **`not_contains`** - Does not contain
- **`starts_with`** - Begins with
- **`ends_with`** - Ends with
- **`greater_than`** - Greater than (numeric)
- **`less_than`** - Less than (numeric)
- **`greater_or_equal`** - Greater than or equal
- **`less_or_equal`** - Less than or equal
- **`is_null`** - Value is null
- **`is_not_null`** - Value is not null
- **`is_empty`** - Value is empty string
- **`is_not_empty`** - Value is not empty
- **`none`** - No comparison (used in find-replace)

---

## Logical Operators

Used to combine multiple conditions:

- **`and`** - All conditions must be true
- **`or`** - At least one condition must be true
- **`not`** - Negates the condition

---

## Tips for Analysis

### Understanding Data Flow
1. **Follow the Flow**: Start with nodes that have lower Sequence numbers
2. **Track Node Connections**: Look at the "Sources" array to see which nodes feed into others
3. **Identify Data Origins**: Find all table-input nodes (no sources)
4. **Identify Data Destinations**: Find all table-output nodes
5. **Trace Transformations**: Follow the path from inputs to outputs

### Key Transformation Points
- **calculated-columns** = New derived fields with business logic
- **group-rows** = Aggregations and summarizations
- **join-tables** = Combining data from multiple sources
- **lookup-columns** = Adding reference data
- **filter-simple** = Row filtering and data reduction
- **transform-data** = Complex field transformations
- **fix-data** = Data quality corrections
- **standardize-data** = Data normalization

### Performance Considerations
1. **Check Enable Status**: Nodes with "Enabled": false are skipped
2. **Look for Temp Fields**: Fields prefixed with "Temp|" are intermediate calculations
3. **Review Process Modes**: Understand rebuild vs incremental impact
4. **Analyze Join Complexity**: Multiple joins can impact performance
5. **Check Filter Placement**: Early filtering reduces data volume

---

## Sample Analysis Workflow

### 1. Inventory Phase
```python
# List all table-input nodes to identify data sources
# List all table-output nodes to identify targets
# Count nodes by type to understand complexity
```

### 2. Mapping Phase
```python
# Trace the path from each input to its outputs using Sources
# Document transformation sequence for each data flow path
# Identify shared transformation nodes (used by multiple paths)
```

### 3. Logic Documentation Phase
```python
# Extract calculated-columns expressions for business logic
# Document group-rows aggregations
# Capture filter conditions
# Note join relationships and conditions
```

### 4. Quality Checks
```python
# Verify all nodes are connected (no orphans)
# Check for disabled nodes that might affect results
# Validate output columns match expected schema
# Review fix-data and standardize-data rules
```

---

## Expression Examples

### Calculated Column Expressions
```sql
-- Date calculations
DATEADD(MONTH, -1, [Period End])  -- Previous month

-- String manipulations
LEFT(SUBSTRING([Connection Name], CHARINDEX('|', [Connection Name])+1, 100),
     CHARINDEX('|', SUBSTRING([Connection Name], CHARINDEX('|', [Connection Name])+1, 100))-1)

-- Conditional logic
CASE 
  WHEN [Status] = 'Active' THEN 1 
  ELSE 0 
END

-- Mathematical operations
[Gross] - [Tax] - [Deductions]
```

### Filter Expressions
```sql
-- Simple filters
[Is Processed] = 'True'
[Amount] > 0

-- Complex filters
[Period End] >= '2025-01-01' AND [Status] = 'Active'

-- Null handling
[Employee ID] IS NOT NULL
```

---

## Data Clone References

Table input and output nodes reference external data tables via:

- **`DataCloneName`** - Human-readable table reference (USED IN DOCUMENTATION)
- **`DataCloneRecId`** - Unique identifier for the table in the system (USED IN DOCUMENTATION)

**CRITICAL**: The documentation generator uses these properties (not the `Name` field) to:
1. Extract the actual table name for display
2. Create table titles in the format: `**Input Table(DataCloneRecId) : DataCloneName**` and `**Output Table(DataCloneRecId) : DataCloneName**`
3. Extract ProcessMode from output table properties for documentation (input tables do not have ProcessMode)

These link the dataflow to actual database tables or views.

## ProcessMode Usage in Documentation Generator

**IMPORTANT NOTE**: The documentation generator handles ProcessMode differently for input vs output tables:

- **Input Tables**: Do NOT have ProcessMode field in their Properties - generator does not extract or display ProcessMode
- **Output Tables**: DO have ProcessMode field in their Properties - generator extracts and displays ProcessMode in:
  - Section 2: Data Lineage Documentation
  - Section 7: Output Tables (Complete Field Listing)

Example output format:
```markdown
### **Output Table(840430) : P1ad - aaa - Output - eivEmpTrans - SQL**
**Process Mode**: rebuild  
**Total Fields**: 12
```

---

## Version Information

The dataflow structure includes versioning at multiple levels:

1. **Dataflow Version** - Top-level `Version` field
2. **App Version** - `_AppVersion` in node properties (e.g., "2025.1.192.0")
3. **Patch Version** - `_PatchVersion` in node properties
4. **Modified Date** - ISO timestamp of last modification

---

## Complete Node Type Summary

| Node Code | Purpose | Key Properties |
|-----------|---------|----------------|
| table-input | Data source | OutputColumns, DataCloneRecId |
| table-output | Data destination | OutputColumns, SelectedColumns, DataCloneRecId |
| calculated-columns | Create derived fields | CalculatedColumns with expressions |
| group-rows | Aggregate data | GroupByColumns, GroupedValues |
| filter-simple | Filter rows | FilterExpression |
| lookup-columns | Add reference data | LookupColumns |
| column-selector | Select/rename columns | RenamedColumns, UnselectedColumnNames |
| join-tables | Combine tables | JoinType, Conditions |
| transform-data | Transform fields | TransformedColumns with expressions |
| find-replace | Replace values | ColumnName, Replacements |
| fix-data | Clean data | ColumnName, Fix rules |
| standardize-data | Normalize data | ColumnName, Rules |

---

*This documentation provides a comprehensive reference for understanding and analyzing ClicData dataflow JSON structures.*