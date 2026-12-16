{
    "dictionary": [
        {
            "schema": "hr",
            "table":  "employee",
            "fields": {
                "email":  "'masked@example.com'::citext",
                "phone":  "'+70000000000'",
                "salary": "0"
            }
        },
        {
            "schema": "billing",
            "table":  "payment_card",
            "fields": {
                "cardholder_name": "'ANON'",
                "pan_last4":       "'0000'"
            }
        },
        {
            "schema": "billing",
            "table":  "customer",
            "fields": {
                "name":   "'CUSTOMER'",
                "tax_id": "'0000000000'"
            }
        }
    ]
}
