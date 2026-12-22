import os
import json
import etlutils
import pandas as pd
import numpy as np
import datetime
from datetime import timedelta
from contextlib import suppress

from pandas.api.types import is_datetime64_any_dtype as is_datetime
from dateutil.relativedelta import relativedelta

import ast
from functools import reduce
from pandas.io.json._normalize import nested_to_record

print(pd.__version__)


class ETLUtils:

    @staticmethod
    def createDefaultDataFrames():
        to_return = {}
        default_mapping_path = os.path.join(
            etlutils.__path__[0], 'DefaultMappings.json')
        with open(default_mapping_path) as default_mapping:
            mappings = json.loads(default_mapping.read())
            for key in mappings:
                to_return[key] = pd.DataFrame(columns=mappings[key])
        return to_return

    @staticmethod
    def addMonths(date, numbOfMonths):
        if (type(date) == str):
            date = ETLUtils.convertDateStrToDateObject(date)
        toReturn = date + relativedelta(months=numbOfMonths)
        return toReturn

    @staticmethod
    def addYears(date, numOfYears):
        if (type(date) == str):
            date = ETLUtils.convertDateStrToDateObject(date)
        toReturn = date + relativedelta(years=numOfYears)
        return toReturn

    @staticmethod
    def addDays(date, numbOfDays):
        if (type(date) == str):
            date = ETLUtils.convertDateStrToDateObject(date)
        toReturn = date + relativedelta(days=numbOfDays)
        return toReturn

    @staticmethod
    def convertDateStrToDateObject(dateStr, format='%Y-%m-%d'):
        if type(dateStr) != str:
            raise ValueError('Date is not in the String format')
        for fmt in (format, '%Y-%m-%d %H:%M:%S', '%Y-%m-%dT%H:%M:%S'):
            try:
                return datetime.datetime.strptime(dateStr, fmt)
            except ValueError:
                continue
        return datetime.datetime.strptime(dateStr.split(' ')[0], '%Y-%m-%d')

    @staticmethod
    def convertStringToArray(strToConvert):
        toReturn = []
        toConvert = strToConvert
        if (type(strToConvert) == str):
            toConvert = [x.strip() for x in strToConvert.split(',')]
        toReturn = toReturn + toConvert
        return toReturn

    @staticmethod
    def readExcelFile(path):
        isDirectory = os.path.isdir(path)
        files = []
        excelData = []
        if isDirectory:
            for entry in os.listdir(path):
                if (os.path.isfile(os.path.join(path, entry)) and not entry.startswith('~$') and (
                        entry.endswith('.xlsx') or entry.endswith('.xls'))):
                    files.append(os.path.join(path, entry))
        else:
            files.append(path)

        for file in files:
            excel = pd.ExcelFile(file)
            sheetNames = excel.sheet_names
            for name in sheetNames:
                sheetData = ETLUtils.readExcelSheetFromExcelFile(file, name)
                excelData.append({name: sheetData})

        processedInputData = {}
        for data in excelData:
            for key in data:
                if processedInputData.get(key, None) is None:
                    processedInputData[key] = []

                processedInputData[key].append(data[key])

        dataToReturn = {}
        for key in processedInputData:
            dataToReturn[key] = pd.concat(processedInputData[key], ignore_index=True)

        return dataToReturn

    @staticmethod
    def readExcelSheetFromExcelFile(file, sheetname):
        if (os.path.exists(file)):
            toReturn = pd.read_excel(file, sheetname)
            toReturn = toReturn.dropna(
                axis=0, how='all', subset=None, inplace=False)
            return toReturn
        else:
            raise Exception('File: {} does not exists'.format(file))

    @staticmethod
    def filterRows(sheet, filterKey, filterValue):
        return sheet[sheet[filterKey] == filterValue]

    @staticmethod
    def convertToExpression(values, expression, conditionPipe):
        expressionToReturn = ''
        for i in values:
            if (expressionToReturn == ''):
                expressionToReturn += '(' + expression.format(i) + ')'
            else:
                expressionToReturn += ' ' + conditionPipe + \
                                      ' (' + expression.format(i) + ')'
        return expressionToReturn

    @staticmethod
    def getSourceColumns(sheet):
        toReturn = []
        for col in sheet.columns.values:
            if (col.__contains__('(source)')):
                toReturn.append(col)
        return toReturn

    @staticmethod
    def getTargetColumns(sheet):
        toReturn = []
        for col in sheet.columns.values:
            if col.__contains__('(source)'):
                col = col.replace('(source)', '').rstrip()
            toReturn.append(col)
        return toReturn

    @staticmethod
    def getStrictTargetColumns(sheet):
        toReturn = []
        for col in sheet.columns.values:
            if (col.__contains__('(source)') == False):
                toReturn.append(col)
        return toReturn

    @staticmethod
    def getAllColumnNames(sheet):
        toReturn = []
        for col in sheet.columns.values:
            toReturn.append(col)
        return toReturn

    @staticmethod
    def getColumnNameByValue(df, valueToSearch, sourceColumns):
        toReturn = ''
        for col in sourceColumns:
            if (col in df and df[col].isin([valueToSearch]).any()):
                toReturn = col
                break
        return toReturn

    @staticmethod
    def createFilterExpressionFromRow(rows, sourceColumns, dataFrameName, dropDuplicates, duplicateColumnName):
        expression = ''
        finalExpression = dataFrameName + '[{}]'
        if (dropDuplicates == True):
            finalExpression += ".drop_duplicates(['" + \
                               duplicateColumnName + "'])"
        count = 0
        for rIndex, row in rows.iterrows():
            expr = ''
            if (rIndex > 0 and count > 0):
                expression += ' & '
            for index in range(len(sourceColumns)):
                col = sourceColumns[index]
                if (col.__contains__('(source)')):
                    colVal = ETLUtils.convertStringToArray(row.loc[col])
                    col = col.replace('(source)', '').rstrip()
                else:
                    colVal = [row.loc[col]]

                if (index > 0):
                    expr += " & (" + ETLUtils.convertToExpression(colVal, dataFrameName + "['" + col + "'] == '{}'",
                                                                  '|') + ")"
                else:
                    expr += ETLUtils.convertToExpression(
                        colVal, dataFrameName + "['" + col + "'] == '{}'", '|')
            expression += expr
            count += 1
        finalExpression = finalExpression.format(expression)
        return finalExpression

    @staticmethod
    def getSubstring(str, startKey, endKey):
        if (str.__contains__(startKey) and str.__contains__(endKey)):
            beginIndex = str.index(startKey) + 1
            endIndex = str.index(endKey)
            str = str[beginIndex:endIndex]
        return str

    @staticmethod
    def getColumnIndexByColumnName(df, colName):
        return df.columns.get_loc(colName)

    @staticmethod
    def doUpdates(updatesSheet, dataFrame):
        dataFrame = ETLUtils.convert_datetime(dataFrame)
        dataFrame = ETLUtils.format_dates(dataFrame)
        sourceColumns = ETLUtils.getSourceColumns(updatesSheet)
        targetColumns = ETLUtils.getStrictTargetColumns(updatesSheet)
        columnNames = ETLUtils.getAllColumnNames(updatesSheet)
        for cIndex, _row in updatesSheet.iterrows():
            if (_row.empty == False):
                rulesDf = pd.DataFrame(columns=columnNames, index=[0])
                rulesDf.loc[0] = pd.Series(_row)
                expression = ETLUtils.createFilterExpressionFromRow(
                    rulesDf, sourceColumns, "dataFrame", False, '')
                print(expression)
                dfToUpdate = dataFrame
                if (expression != 'dataFrame[]'):
                    dfToUpdate = eval(expression)
                ETLUtils.updateData(rulesDf, dfToUpdate, dataFrame)

    @staticmethod
    def executeCustomMethod(colVal, val, refCol):
        if (colVal.__contains__('addMonths') and str(val) != ''):
            addMonthsFunction = colVal.replace(
                '[' + refCol + ']', "'" + str(val) + "'")
            val = eval('ETLUtils.' + addMonthsFunction)
        return val

    @staticmethod
    def sortDataFrame(dataFrame, sortKeys, asc=True):
        return dataFrame.sort_values(sortKeys, ascending=asc)

    @staticmethod
    def resolveSubstrings(string, startKey, endKey, df, originalDf):
        index = 0
        while True:
            if (type(string) == str and (string.__contains__(startKey) and string.__contains__(endKey))):
                if (string.startswith("VLOOKUP") == False):
                    toReplace = ETLUtils.getSubstring(string, startKey, endKey)
                    columnIndex = originalDf.columns.get_loc(toReplace) + 1
                    string = string.replace(startKey + toReplace + endKey,
                                            'INDIRECT(ADDRESS(ROW(),' + str(columnIndex) + ', 2))')
                elif (string.startswith("VLOOKUP") == True):
                    columnRange = 'MID(ADDRESS(ROW(),COLUMN()),2,SEARCH("$",ADDRESS(ROW(),COLUMN()),2)-2)'
                    toReplace = ETLUtils.getSubstring(string, startKey, endKey)
                    if (index == 0):
                        columnIndex = originalDf.columns.get_loc(toReplace) + 1
                        string = string.replace(startKey + toReplace + endKey,
                                                'INDIRECT(ADDRESS(ROW(),' + str(columnIndex) + ', 2))')
                    else:
                        string = string.replace(
                            startKey + toReplace + endKey, columnRange)

                    index += 1
            else:
                break
        return string

    @staticmethod
    def updateData(rules, dfToUpdate, originalDf):
        for index, rule in rules.iterrows():
            if (dfToUpdate.empty == False):
                for rIndex, _row in dfToUpdate.iterrows():
                    _dfToUpdatecolumnNames = ETLUtils.getAllColumnNames(
                        dfToUpdate)
                    _dfToUpdate = pd.DataFrame(
                        columns=_dfToUpdatecolumnNames, index=[0])
                    _dfToUpdate.loc[0] = pd.Series(_row)
                    for col in rules.columns.values:
                        __col = col
                        if (__col.__contains__('(source)')):
                            __col = __col.replace('(source)', '').rstrip()
                        if (__col in _dfToUpdate):
                            rVal = rule[col]
                            val = _dfToUpdate[__col].values[0]
                            if (type(rule[col]) == str and (rVal.startswith('EXRULE:'))):
                                colVal = rule[col]
                                colVal = colVal.replace('EXRULE:', '').rstrip()
                                colVal = '=' + \
                                         ETLUtils.resolveSubstrings(
                                             colVal, '[', ']', _dfToUpdate, originalDf)
                                print(colVal)
                                originalDf.loc[rIndex, __col] = colVal
                            elif (type(rule[col]) == str and (rVal.__contains__('[') and rVal.__contains__(']'))):
                                colVal = rule[col]
                                refCol = ETLUtils.getSubstring(
                                    colVal, '[', ']')
                                if (refCol in _dfToUpdate):
                                    val = _dfToUpdate[refCol].values[0]
                                    val = ETLUtils.executeCustomMethod(
                                        colVal, val, refCol)
                                    originalDf.loc[rIndex, __col] = val

    @staticmethod
    def inferData(rules, uniqueDf, outputDataFrame):
        for index, rule in rules.iterrows():
            if (uniqueDf.empty == False):
                data = uniqueDf.copy(deep=True)
                for col in rules.columns.values:
                    __col = col
                    if (__col.__contains__('(source)')):
                        __col = __col.replace('(source)', '').rstrip()
                    if (__col in data):
                        val = rule[col]
                        if (type(rule[col]) == str and (val.__contains__('[') and val.__contains__(']'))):
                            refCol = rule[col].replace(
                                '[', '').replace(']', '')
                            if (refCol in uniqueDf):
                                val = uniqueDf[refCol]
                        data[__col] = val
                outputDataFrame.append(data)
        return outputDataFrame

    @staticmethod
    def doInference(rulesFile, dataFrame, columnsToDrop):
        rulesSheet = ETLUtils.readExcelSheetFromExcelFile(
            rulesFile, 'Inference')
        sourceColumns = ETLUtils.getSourceColumns(rulesSheet)
        sourceRuleDataFrame = ETLUtils.filterRows(
            rulesSheet, 'Inference Type', 'Source')
        targetRuleDataFrame = ETLUtils.filterRows(
            rulesSheet, 'Inference Type', 'Target')
        outputDf = [dataFrame]
        groups = targetRuleDataFrame.groupby('Rule').groups
        for group in groups:
            sourceRules = ETLUtils.filterRows(
                sourceRuleDataFrame, 'Rule', group)
            expression = ETLUtils.createFilterExpressionFromRow(sourceRules, sourceColumns, "dataFrame", True,
                                                                columnsToDrop)
            uniqueDf = eval(expression)
            if (uniqueDf.empty == False and uniqueDf.shape[0] > 0):
                columnName = ETLUtils.getColumnNameByValue(
                    targetRuleDataFrame, group, sourceColumns)
                rules = targetRuleDataFrame[targetRuleDataFrame[columnName] == group]
                ETLUtils.inferData(rules, uniqueDf, outputDf)
        return pd.concat(outputDf, axis=0, ignore_index=True, sort=False)

    @staticmethod
    def convert_datetime(df):
        object_cols = [
            col for col, col_type in df.dtypes.items() if col_type == 'object']

        def _maybe_to_datetime(series):
            converted = pd.to_datetime(series, errors='coerce')
            if series.notna().sum() and converted.isna().sum() > series.isna().sum():
                non_null = series.notna().sum()
                newly_na = converted.isna().sum() - series.isna().sum()
                if non_null and newly_na / non_null > 0.5:
                    return series
            return converted

        for col in object_cols:
            df[col] = _maybe_to_datetime(df[col])
        return df

    @staticmethod
    def format_dates(df, format='%Y-%m-%d'):
        # Only columns that already hold datetimes are written as dates. Text and number columns are
        # never parsed: guessing date columns from the first value blanked whole name and ID columns,
        # such as Chargebee invoice numbers like 2020-02-1802 (ECSAPP-161389).
        date_cols = [
            column for column in df.columns if is_datetime(df[column])]
        for col in date_cols:
            df[col] = df[col].dt.strftime(format).replace('NaT', '')
        return df


    @staticmethod
    def readRevlockDefaultRules(ruleFile):
        toReturn = {}
        rules = ETLUtils.readExcelFile(ruleFile)
        for key in rules:
            toReturn[key] = {}
            for rIndex, _row in rules[key].iterrows():
                toReturn[key][_row['SourceCol']] = _row['TargetCol']
        return toReturn

    @staticmethod
    def populate_customer_address(df, col_street="BillingStreet", col_city="BillingCity", col_state="BillingState",
                                  col_postalCode="BillingPostalCode", col_country="BillingCountry"):
        return ETLUtils.getCustomerAddress(df[col_street], df[col_city], df[col_state], df[col_postalCode],
                                           df[col_country])

    @staticmethod
    def getCustomerAddress(street, city, state, postalCode, country):

        address = street.map(str) + ', ' \
                  + city.map(str) + ', ' \
                  + state.map(str) + ', ' \
                  + postalCode.map(lambda x: x if type(x) is str else "{:.0f}".format(x)) + ', ' \
                  + country.map(str)
        address = address.map(lambda x: x.replace(
            "nan, ", "").replace(", nan", ""))
        return address

    @staticmethod
    def convert_string_to_json(data):
        if isinstance(data, dict):
            for k, v in data.items():
                if isinstance(v, dict) and len(v) > 0:
                    for _k, _v in v.items():
                        if isinstance(_v, str):
                            data[k][_k] = json.loads(_v)

    @staticmethod
    def JsonParser(data):
        to_return = ast.literal_eval(data)
        if isinstance(to_return, list):
            for index in range(len(to_return)):
                ETLUtils.convert_string_to_json(to_return[index])
        return to_return

    @staticmethod
    def readCSVFile(file, **kwargs):
        return pd.read_csv(file, error_bad_lines=False, **kwargs)

    @staticmethod
    def readCSVFiles(path, **kwargs):
        isDirectory = os.path.isdir(path)
        files = []
        toReturn = {}
        if (isDirectory):
            for entry in os.listdir(path):
                if (os.path.isfile(os.path.join(path, entry)) and os.path.join(path, entry).endswith('.csv')):
                    files.append(os.path.join(path, entry))
        else:
            files.append(path)
        for file in files:
            splitedPath = file.split('/')
            filename = splitedPath[len(splitedPath) - 1].split('.csv')[0]
            if '_' in filename:
                filename = filename.split('_')[0]

            if '-' in filename:
                filename = filename.split('-')[0]

            if (filename not in toReturn):
                print('Reading file: {} '.format(filename))
                toReturn[filename] = ETLUtils.readCSVFile(file, **kwargs)
        return toReturn

    @staticmethod
    def create_target_df(df, target_columns):
        if target_columns is not None:
            if isinstance(target_columns, list):
                return df[target_columns]
            elif isinstance(target_columns, dict):
                idx1 = pd.Index(target_columns.keys())
                idx2 = pd.Index(df.columns)
                target_column_names = idx1.intersection(idx2).array
                return df[target_column_names].rename(columns=target_columns)
        return df

    @staticmethod
    def normalize_object(df, column_name, source_columns, **kwargs):
        child_df = df[source_columns]

        def flatten(y): return pd.Series(nested_to_record(y, sep='.'))

        child_df = pd.concat([child_df, child_df[column_name].apply(flatten).add_prefix(f"{column_name}.")], axis=1)

        return child_df

    @staticmethod
    def normalize_array_prop(df, column_name, source_columns, **kwargs):
        child_df = df[source_columns]
        child_df = child_df.explode(column_name)

        def flatten(y): return pd.Series(nested_to_record(y, sep='.'))

        child_df = pd.concat([child_df, child_df[column_name].apply(
            flatten).add_prefix(f"{column_name}.")], axis=1)

        return child_df

    @staticmethod
    def array_prop_to_columns(df, column_name, source_columns, **kwargs):
        reducer = kwargs.get(
            'reducer', ETLUtils.array_to_dict_reducer('Name', 'Value'))
        child_df = df[source_columns]
        child_df = child_df.pipe(
            lambda x: x.drop(column_name, 1).join(
                x[column_name].apply(
                    lambda y: pd.Series(reduce(reducer, y, {})))
            )
        )
        return child_df

    @staticmethod
    def array_to_dict_reducer(key_prop, value_prop):
        def reducer(result, value):
            result[value[key_prop]] = value[value_prop]
            return result

        return reducer

    @staticmethod
    def expand_json_column(df, json_column):
        expander = json_column.pop('expander')
        column_name = json_column.pop('column_name')
        return expander(df, column_name, df.columns, **json_column)

    @staticmethod
    def writeFile(dfMapToWrite, outputFile, **kwargs):
        parse_dates = kwargs.get('parse_dates', True)
        writer = pd.ExcelWriter(outputFile, engine='xlsxwriter', datetime_format='yyyy-mm-dd hh:mm:ss',
                                date_format='yyyy-mm-dd')
        for key in dfMapToWrite:
            print('Writing {} Sheet'.format(key))
            dataFrame = dfMapToWrite[key]
            if parse_dates:
                dataFrame = ETLUtils.convert_datetime(dataFrame)
                dataFrame = ETLUtils.format_dates(dataFrame)
            dataFrame.to_excel(writer, index=None, header=True, sheet_name=key)
        writer.close()

    @staticmethod
    def get_snapshot(snapshot_dir, stream, column_mapping=None):
        snap_path = f"{snapshot_dir}/{stream}.snapshot.csv"

        # Ensure file exists
        if os.path.isfile(snap_path) is False:
            return None

        # Read the old snapshot, if present
        snap_df = pd.read_csv(snap_path)

        if column_mapping is not None:
            return ETLUtils.fix_datatypes(snap_df, column_mapping)
        else:
            return snap_df

    @staticmethod
    def combine_with_snapshot(snapshot_dir, stream, key, data_df, column_mapping=None, persist=False, override=False,
                              drop_duplicates=True):
        # get updated after merge but no persist.
        return ETLUtils.update_snapshot(snapshot_dir, stream, key, data_df, persist, override, column_mapping, None,
                                        None, drop_duplicates)

    @staticmethod
    def update_snapshot(snapshot_dir, stream, key, data_df, persist=True, override=False, column_mapping=None,
                        drop_column=None, sort_columns=None, drop_duplicates=True):
        snap_df = data_df

        if drop_duplicates:
            snap_df = snap_df.drop_duplicates(key, keep="last")

        if not override:
            # Get the old snapshot dataframe
            psnap_df = ETLUtils.get_snapshot(snapshot_dir, stream, column_mapping)

            if psnap_df is not None:
                if column_mapping is None:
                    ETLUtils.fix_ids(psnap_df, key)
                    ETLUtils.fix_ids(snap_df, key)

                psnap_df = psnap_df.set_index(key)
                snap_df = snap_df.set_index(key)

                snap_df = pd.concat([psnap_df[~psnap_df.index.isin(snap_df.index)], snap_df])

                snap_df = snap_df.reset_index()
        if drop_column is not None:
            snap_df = snap_df.drop(columns=drop_column, errors='ignore')
        if persist:
            # Save this snapshot in correct spot
            snap_path = f"{snapshot_dir}/{stream}.snapshot.csv"
            snap_df.to_csv(snap_path, index=False)

        if sort_columns is not None:
            snap_df.sort_values(by=sort_columns)

        return snap_df

    @staticmethod
    def convertToString(df, column_name):
        df[column_name] = df[column_name].fillna('')
        return df[column_name].astype(str)

    @staticmethod
    def convertToDate(df, column_name):
        # pandas 2.2+ may infer a single day format then fail on mixed
        # "YYYY-MM-DD" vs "YYYY-MM-DD 00:00:00" / Timestamp strings.
        # Drop tz without normalize() so snapshot/change-detection equality
        # stays aligned with prior (time-preserving) behavior.
        parsed = pd.to_datetime(df[column_name], format="mixed", errors="coerce", utc=True)
        return parsed.dt.tz_convert(None)

    @staticmethod
    def convertToNumber(df, column_name):
        return pd.to_numeric(df[column_name])

    @staticmethod
    def convertToInteger(df, column_name):
        return df[column_name].astype(int)

    @staticmethod
    def fix_datatypes(df, column_mapping):
        target_df = df

        convertTo = {
            "string": ETLUtils.convertToString,
            "datetime": ETLUtils.convertToDate,
            "number": ETLUtils.convertToNumber,
            "integer": ETLUtils.convertToInteger,
        }

        for target_column in column_mapping.keys():

            if target_column not in target_df:
                continue

            column_metadata = column_mapping[target_column]

            if isinstance(column_metadata, str):
                column_type = "string"
            else:
                column_type = column_metadata.get("type", "string")

            target_df.loc[:, target_column] = convertTo[column_type](
                target_df, target_column)

        if 'Sync Source' not in target_df:
            return target_df[column_mapping.keys()]
        else:
            return target_df[list(column_mapping.keys()) + ['Sync Source']]

    @staticmethod
    def fix_precision(df, precision_column, precision):
        target_df = df

        for target_column in precision_column:
            if target_column in target_df:
                target_df[target_column] = target_df[target_column].round(precision)

        return target_df

    @staticmethod
    def create_target_dataframe(df, column_mapping):
        target_df = df.copy(deep=True)

        convertTo = {
            "string": ETLUtils.convertToString,
            "datetime": ETLUtils.convertToDate,
            "number": ETLUtils.convertToNumber,
            "integer": ETLUtils.convertToInteger,
        }

        print(column_mapping.keys())
        for target_column in column_mapping.keys():

            column_metadata = column_mapping[target_column]

            if isinstance(column_metadata, str):
                column_metadata = {
                    "source_column": column_metadata, "column_type": "string", "default": ""}

            if column_metadata.get('source_column', None) is not None:
                source_column = column_metadata['source_column']
                column_type = column_metadata.get("type", "string")
                if source_column not in target_df:
                    target_df.loc[:, target_column] = column_metadata.get("default", None)
                else:
                    target_df.loc[:, target_column] = convertTo[column_type](
                        target_df, source_column)

            elif column_metadata.get('use_function', None) is not None:
                function = column_metadata['use_function']
                column_type = column_metadata.get("type", "string")

                if isinstance(function, str):
                    # Client chose to run a product standard function.
                    use_function = getattr(
                        ETLUtils, column_metadata['use_function'])
                else:
                    # Client has there on custom function.
                    use_function = function

                target_df.loc[:, target_column] = use_function(target_df)
            elif column_metadata.get('default', None) is not None:
                if target_df.empty:
                    target_df[target_column] = None
                else:
                    target_df.loc[:, target_column] = column_metadata['default']

        return target_df[column_mapping.keys()]

    @staticmethod
    def transform_dataframe(df, table_metadata, sync_source=None):

        _source_df = df
        if table_metadata.get('source_primary_key', None) is not None:
            _source_df = df.drop_duplicates(
                subset=table_metadata['source_primary_key'], keep="last")

        if table_metadata.get('json_columns', None) is not None:
            for json_column in table_metadata['json_columns']:
                _source_df = ETLUtils.expand_json_column(
                    _source_df, json_column)

        if table_metadata.get('filter', None) is not None:
            _source_df = table_metadata['filter'](_source_df)

        if table_metadata.get('column_mapping', None) is not None:
            _source_df = ETLUtils.create_target_dataframe(
                _source_df, table_metadata['column_mapping'])

        if sync_source is not None:
            _source_df['Sync Source'] = sync_source

        return _source_df

    @staticmethod
    def dateDiffIgnoreLeapDay(startDate, endDate):
        endDate = endDate + timedelta(days=1)
        diff = (endDate - startDate).days

        for year in range(startDate.year, endDate.year + 1, 1):
            date = None
            with suppress(ValueError):
                date = datetime.datetime(year, 2, 29)

            if date is not None and startDate < date < endDate:
                diff = diff - 1

        return diff

    @staticmethod
    def establish_directories(global_vars, additional_params=[]):

        def get_var(var_name, default_value):
            return os.getenv(var_name, global_vars.get(var_name, default_value))

        ROOT_DIR = get_var("ROOT_DIR", "/home/etl")
        parameters = {
            "ROOT_DIR": ROOT_DIR,
            "base_input_dir": get_var("base_input_dir", f"{ROOT_DIR}/sync-output"),
            "output_dir": get_var("output_dir", f"{ROOT_DIR}/etl-output"),
            "snapshot_dir": get_var("snapshot_dir", f"{ROOT_DIR}/snapshots"),
            "config_json": get_var("config_json", f"{ROOT_DIR}/config.json"),
            "today": get_var("today", None)
        }

        if parameters["today"] is None:
            parameters["today"] = datetime.date.today()
        else:
            parameters["today"] = datetime.datetime.strptime(parameters["today"], '%Y%m%d')

        print(json.dumps(parameters, indent=4, sort_keys=True, default=str))

        with suppress(FileExistsError):
            os.makedirs(parameters["base_input_dir"])
        with suppress(FileExistsError):
            os.makedirs(parameters["output_dir"])
        with suppress(FileExistsError):
            os.makedirs(parameters["snapshot_dir"])

        # Establis config.json path.
        config_json = parameters["config_json"]

        if not os.path.exists(config_json):
            config_json = f"{parameters['snapshot_dir']}/config.json"

        if not os.path.exists(config_json):
            config_json = None

        parameters['config_json'] = config_json

        # ETLUtils.stop_etl_if_snapshot_missing(parameters["snapshot_dir"])

        to_return = [
            parameters["base_input_dir"],
            parameters["output_dir"],
            parameters["snapshot_dir"],
            parameters["today"]
        ]

        for variable in additional_params:
            to_return.append(parameters[variable])

        return tuple(to_return)

    @staticmethod
    def load_config_json(config_json, config_vars):

        if config_json is None:
            return tuple(config_vars.values())

        print(f"Loading config.json file from {config_json}.")
        with open(config_json) as f:
            config_json_data = json.load(f)

        return ETLUtils.load_config_json_data(config_json_data, config_vars)

    @staticmethod
    def load_config_json_data(config_json_data, config_vars):

        if config_json_data is None:
            return tuple(config_vars.values())

        toReturn = []
        for variable in config_vars.keys():
            if variable in config_json_data and config_json_data[variable] != "":
                toReturn.append(config_json_data[variable])
            else:
                toReturn.append(config_vars[variable])

        return tuple(toReturn)

    @staticmethod
    def ensure_same_dtypes(source, target):
        for column in source.columns:
            if column not in target:
                target[column] = np.nan

            source_dtype = source[column].dtypes.name
            target_dtype = target[column].dtypes.name

            if source[column].isnull().all():
                # numpy 2 / pandas 2: casting an all-null object column to int64 fails;
                # seed numeric dtype then restore nulls (same pattern as lib_shared).
                if target_dtype == 'int64' or target_dtype == 'float64':
                    source[column] = 0
                    source[column] = source[column].astype(target_dtype)
                    source[column] = np.nan
                else:
                    source[column] = source[column].astype(target_dtype)
            else:
                if source_dtype == 'object':
                    target[column] = target[column].where(target[column].isna(), target[column].astype(str))
                else:
                    # If target or source is float.
                    if source_dtype == 'float64' or target_dtype == 'float64':
                        source_dtype = 'float64'

                    target[column] = target[column].astype(source_dtype)

        return target

    def fix_ids(df, columns):
        for column_name in columns:
            if column_name not in df:
                continue
            df[column_name] = df[column_name].fillna("").astype(str).str.replace(r"\.0$", "", regex=True)

    # Compares the input new dataframe with an existing dataframe and returns data that have atleast one change.
    @staticmethod
    def get_data_with_changes(stream, new_df, snapshot_dir, group_key, unique_key, ignore_columns=[], fillna_values=None, id_columns=None, precision_columns=None, precision=2):
        checkpoint = datetime.datetime.utcnow()

        new_df = new_df.drop_duplicates(subset=unique_key, keep='first')

        new_df = ETLUtils.format_dates(new_df)

        changed_data = None
        unchanged_data = None

        # Load data from prior run.
        prior_df = ETLUtils.get_snapshot(snapshot_dir, stream)
        ETLUtils.fix_ids(new_df, unique_key if id_columns is None else id_columns)

        # If there is no Prior data return new data.
        if prior_df is None:
            # Persist new data so it can be used to determine diff in next run
            new_df = ETLUtils.ensure_same_dtypes(new_df, new_df)
            ETLUtils.update_snapshot(snapshot_dir, stream, unique_key, new_df, True, True)
            return (new_df, new_df)
        else:
            # fix Ids
            ETLUtils.fix_ids(prior_df, unique_key if id_columns is None else id_columns)

            # fix precision on prior data
            if precision_columns is not None:
                prior_df = ETLUtils.fix_precision(prior_df, precision_columns, precision)

        prior_df = ETLUtils.ensure_same_dtypes(new_df, prior_df)

        if fillna_values is not None:
            prior_df = prior_df.fillna(value=fillna_values)

        # Preserve original list of columns
        columns_df = new_df.columns.tolist()

        # Get IDs for all groups
        all_group_ids = new_df[group_key].drop_duplicates()

        ## -- START - Step (1) Select from prior snapshot which does not exist in new stapshot -- ##
        marked_prior_df = pd.merge(
            left=prior_df,
            right=all_group_ids,
            on=group_key,
            how='outer',
            indicator=True
        )

        marked_prior_df = marked_prior_df[marked_prior_df['_merge'] != 'right_only']
        marked_prior_df = ETLUtils.ensure_same_dtypes(new_df, marked_prior_df)

        # These order have no change from prior month
        no_change_prior_df = marked_prior_df[marked_prior_df['_merge'] == 'left_only'].drop(columns='_merge')

        # add to unchanged data
        if not no_change_prior_df.empty:
            unchanged_data = pd.concat([unchanged_data, no_change_prior_df])
        ## -- END - Step (1) - Select from prior snapshot which does not exist in new stapshot -- ##

        print(f"Get updates [{stream}] | Step  1 | Select from prior snapshot which does not exist in new stapshot | time {datetime.datetime.utcnow() - checkpoint}")
        checkpoint = datetime.datetime.utcnow()

        ## -- START - Step (2) - Now let find groups where group item count is different either in prior or new -- ##
        df1 = pd.merge(
            left=new_df,
            right=marked_prior_df[marked_prior_df['_merge'] == 'both'].drop(columns='_merge'),
            on=unique_key,
            how='outer',
            indicator=True
        )

        # These orders were changed such that number of records where different.
        changed_orders = df1[df1['_merge'] != 'both'][group_key].drop_duplicates()
        changed_orders_df = pd.merge(
            left=new_df,
            right=changed_orders,
            on=group_key,
            how='inner'
        )

        if not changed_orders_df.empty:
            changed_data = pd.concat([changed_data, changed_orders_df], sort=False)
        ## -- END - Step (2) - Now let find groups where group item count is different either in prior or new -- ##

        print(f"Get updates [{stream}] | Step  2 | Now let find groups where group item count is different either in prior or new | time {datetime.datetime.utcnow() - checkpoint}")
        checkpoint = datetime.datetime.utcnow()

        ## -- START - Step (2) - Now lets create dataframe for remaining and find if something changed.
        remaining_df = pd.merge(
            left=new_df,
            right=changed_orders,
            on=group_key,
            indicator=True,
            how='left'
        )

        # For order that are already esblised to have chaged are removed from changed_orders.
        remaining_orders = remaining_df[remaining_df['_merge'] == 'left_only'][group_key].drop_duplicates()

        # If there is atleast one remaining
        if not remaining_orders.empty:
            # Select all remaining from prior_df
            prior_df_2 = pd.merge(
                left=prior_df[columns_df],
                right=remaining_orders,
                on=group_key,
                how='inner'
            )

            # Select all remaining from new_df
            new_df_2 = pd.merge(
                left=new_df[columns_df],
                right=remaining_orders,
                on=group_key,
                how='inner'
            )

            # Make sure there data types for all columns are same between two dataframes.
            # The reason we do this is becuase when data is saved to CSV and loaded back again, panda sometime changes the datatypes.
            prior_df_2 = ETLUtils.ensure_same_dtypes(new_df_2, prior_df_2)

            # Sort and group records by group key for prior df.
            prior_df_2 = prior_df_2.sort_values(unique_key)

            # Sort and group records by group key for new df.
            new_df_2 = new_df_2.sort_values(unique_key)

            comp_columns = [column for column in columns_df if column not in ignore_columns]

            n = new_df_2[comp_columns].reset_index(drop=True)
            p = prior_df_2[comp_columns].reset_index(drop=True)

            # need to account for np.nan != np.nan returning True hence the expression after "$"     below
            n['has_changed'] = ((n != p) & ~(n.isnull() & p.isnull())).any(axis=1)

            # Get all groups which have changed.
            changed_groups = n[n['has_changed']][group_key].drop_duplicates()

            final_diff = pd.merge(
                left=new_df_2,
                right=changed_groups,
                on=group_key,
                how='left',
                indicator=True
            )

            # Any thing that is not changes i.e. left only.
            unchanged = final_diff[final_diff['_merge'] == 'left_only'].drop(columns='_merge')
            unchanged_data = pd.concat([unchanged_data, unchanged])

            # All that has changed..
            changed = final_diff[final_diff['_merge'] == 'both'].drop(columns='_merge')
            changed_data = pd.concat([changed_data, changed])


        print(f"Get updates [{stream}] | Step  3 | Process remaining population to find changes | time {datetime.datetime.utcnow() - checkpoint}")
        checkpoint = datetime.datetime.utcnow()

        # If there is no change return nothing.
        if (not isinstance(changed_data, pd.DataFrame)) and changed_data == None:
            return (None, prior_df)

        # If there is no change return nothing.
        if isinstance(changed_data, pd.DataFrame) and changed_data.empty:
            return (None, prior_df)

        # Preserve full data so that it can be used to compare in the next run.
        full_data = pd.concat([changed_data, unchanged_data])
        full_data = full_data.loc[:, columns_df]
        ETLUtils.update_snapshot(snapshot_dir, stream, unique_key, full_data, True, True)

        print(f"Get updates [{stream}] | Step  4 | Update snapshot to next job | time {datetime.datetime.utcnow() - checkpoint}")

        return (changed_data, full_data)

    @staticmethod
    def stop_etl_if_snapshot_missing(path):
        is_test = os.getenv("IS_TEST", "FALSE")

        if is_test == "FALSE" and ETLUtils.is_empty_dir(path):
            print(f"Snapshot folder is missing. Stopped processing ETL....")
            raise RuntimeError()

    @staticmethod
    def is_empty_dir(path):

        # Getting the list of directories
        dir = os.listdir(path)

        # Checking if the list is empty or not
        if len(dir) == 0:
            return True

        return False