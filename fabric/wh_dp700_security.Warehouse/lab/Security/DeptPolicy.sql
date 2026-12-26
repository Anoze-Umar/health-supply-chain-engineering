CREATE SECURITY POLICY [lab].[DeptPolicy]
    ADD FILTER PREDICATE [lab].[fn_dept_filter]([Department]) ON [lab].[Sales]
    WITH (STATE = ON);


GO