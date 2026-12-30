Files are available in '/Library/ODBC/arrow-odbc' after installation.

To set up a connection, you can use DSN to store your data source connection information.
You can edit the odbc.ini files directly, or use 'iODBC Data Source Administrator', which is an optional tool.
To use 'iODBC Data Source Administrator':
1. Open 'iODBC Data Source Administrator'.
2. To create a user DSN, go to 'User DSN' tab and click 'Add'.
3. Select 'Apache Arrow Flight SQL ODBC Driver' and click 'Finish'.
4. Enter DSN name and connection string values.
For the list of all supported options, check '/Library/ODBC/arrow-odbc/doc/connection-options.md'.
5. Click 'OK' to save the DSN.
