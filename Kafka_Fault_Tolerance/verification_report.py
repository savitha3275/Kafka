def generate_report(producer_metrics, consumer_metrics):

    report = f"""

STREAMPULSE KAFKA FAULT TOLERANCE REPORT

PRODUCER
Events produced: {producer_metrics['total_produced']}
Events delivered: {producer_metrics['total_delivered']}
Events failed: {producer_metrics['total_failed']}

CONSUMER
Events consumed: {consumer_metrics['total']}
Unique events: {consumer_metrics['unique']}
Duplicates: {consumer_metrics['duplicates']}
Missing: {consumer_metrics['missing']}

"""

    print(report)