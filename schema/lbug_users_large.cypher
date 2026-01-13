CREATE NODE TABLE User (id INT64 PRIMARY KEY, completion_percentage INT64, gender STRING, age INT64);
CREATE REL TABLE Friend (FROM User TO User);
