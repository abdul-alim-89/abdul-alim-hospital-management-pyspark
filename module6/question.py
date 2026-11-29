import json


def get_total_stages(operations):
    wide_transformations = {"groupBy", "join", "distinct"}
    actions = {"collect", "count", "save"}

    wide_count = 0
    total_stages = 0

    for operation in operations:
        if operation in wide_transformations:
            wide_count += 1
        elif operation in actions:
            total_stages += wide_count + 1

    return total_stages


operation_json = json.dumps(["map", "filter" "groupBy", "filter", "join", "distinct", "count", "save",])
operations = json.loads(operation_json)

result = get_total_stages(operations)

print(f"Total number of stages: {result}")