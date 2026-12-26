CREATE FUNCTION lab.fn_dept_filter(@Department AS VARCHAR(20))
RETURNS TABLE WITH SCHEMABINDING
AS RETURN
SELECT 1 AS allowed
FROM lab.UserDept AS u
WHERE u.UserEmail = USER_NAME()
  AND (u.Department = @Department OR u.Department = 'ALL');

GO