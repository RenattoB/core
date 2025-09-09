"""
Enhanced utility functions for sanitizing column names and schemas for Delta Lake compatibility.

This version preserves nested structures by recursively sanitizing field names
instead of converting entire structs to JSON strings.
"""
import yaml
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, ArrayType
import re


def load_structtype_from_yaml_list(yaml_path: str, key: str) -> StructType:
    """
    Carga un StructType de Spark desde un archivo YAML que contiene una lista de campos.

    Args:
        yaml_path (str): Ruta al archivo YAML.
        key (str): Clave que contiene la lista de campos (por ejemplo: 'amplitude_events').

    Returns:
        StructType: El esquema de Spark generado.
    """
    with open(yaml_path, 'r') as file:
        schema_dict = yaml.safe_load(file)

    if key not in schema_dict:
        raise KeyError(f"La clave '{key}' no existe en el archivo YAML.")

    fields_list = schema_dict[key]

    try:
        return StructType.fromJson({'type': 'struct', 'fields': fields_list})
    except Exception as e:
        raise ValueError(f"Error al convertir los campos a StructType: {e}")


def sanitize_column_name(col_name):
    """
    Sanitize column names by replacing invalid characters for Delta Lake.
    Invalid characters: ' ,;{}()\n\t=' and square brackets []

    Args:
        col_name (str): The original column name to sanitize

    Returns:
        str: The sanitized column name with invalid characters replaced by underscores
    """
    # Replace invalid characters with underscores
    invalid_chars = [' ', ',', ';', '{', '}', '(', ')', '\n', '\t', '=', '[', ']']
    sanitized_name = col_name
    for char in invalid_chars:
        sanitized_name = sanitized_name.replace(char, '_')

    # Remove multiple consecutive underscores
    while '__' in sanitized_name:
        sanitized_name = sanitized_name.replace('__', '_')

    # Remove leading/trailing underscores
    sanitized_name = sanitized_name.strip('_')

    return sanitized_name


def create_column_mapping(schema, parent_path=""):
    """
    Create a mapping of original column paths to sanitized column paths.

    Args:
        schema (StructType): The schema to analyze
        parent_path (str): The parent path for nested fields

    Returns:
        dict: Mapping of original paths to sanitized paths
    """
    mapping = {}

    for field in schema.fields:
        current_path = f"{parent_path}.{field.name}" if parent_path else field.name
        sanitized_name = sanitize_column_name(field.name)
        sanitized_path = f"{parent_path}.{sanitized_name}" if parent_path else sanitized_name

        mapping[current_path] = sanitized_path

        # Recursively handle nested structs
        if isinstance(field.dataType, StructType):
            nested_mapping = create_column_mapping(field.dataType, current_path)
            mapping.update(nested_mapping)
        elif isinstance(field.dataType, ArrayType) and isinstance(field.dataType.elementType, StructType):
            nested_mapping = create_column_mapping(field.dataType.elementType, current_path)
            mapping.update(nested_mapping)

    return mapping


def sanitize_schema_recursive(schema):
    """
    Recursively sanitize column names in a schema while preserving structure.

    Args:
        schema (StructType): The PySpark schema to sanitize

    Returns:
        StructType: A new schema with sanitized column names
    """

    def sanitize_field(field):
        sanitized_name = sanitize_column_name(field.name)

        if isinstance(field.dataType, StructType):
            # Recursively sanitize nested struct fields
            sanitized_fields = [sanitize_field(nested_field) for nested_field in field.dataType.fields]
            return StructField(sanitized_name, StructType(sanitized_fields), field.nullable, field.metadata)
        elif isinstance(field.dataType, ArrayType) and isinstance(field.dataType.elementType, StructType):
            # Handle arrays of structs
            sanitized_element_fields = [sanitize_field(nested_field) for nested_field in
                                        field.dataType.elementType.fields]
            sanitized_element_type = StructType(sanitized_element_fields)
            return StructField(sanitized_name, ArrayType(sanitized_element_type, field.dataType.containsNull),
                               field.nullable, field.metadata)
        else:
            return StructField(sanitized_name, field.dataType, field.nullable, field.metadata)

    return StructType([sanitize_field(field) for field in schema.fields])


def generate_select_expressions(original_schema, sanitized_schema):
    """
    Generate select expressions to rename nested fields while preserving structure.

    Args:
        original_schema (StructType): Original schema
        sanitized_schema (StructType): Sanitized schema

    Returns:
        list: List of select expressions
    """
    select_expressions = []

    for orig_field, san_field in zip(original_schema.fields, sanitized_schema.fields):
        if isinstance(orig_field.dataType, StructType):
            # Create a struct with renamed fields
            nested_expressions = []
            for orig_nested, san_nested in zip(orig_field.dataType.fields, san_field.dataType.fields):
                if orig_nested.name != san_nested.name:
                    nested_expressions.append(F.col(f"{orig_field.name}.{orig_nested.name}").alias(san_nested.name))
                else:
                    nested_expressions.append(F.col(f"{orig_field.name}.{orig_nested.name}"))

            if nested_expressions:
                select_expressions.append(F.struct(*nested_expressions).alias(san_field.name))
            else:
                select_expressions.append(F.col(orig_field.name).alias(san_field.name))
        else:
            # Simple field rename
            if orig_field.name != san_field.name:
                select_expressions.append(F.col(orig_field.name).alias(san_field.name))
            else:
                select_expressions.append(F.col(orig_field.name))

    return select_expressions


def sanitize_dataframe_columns_enhanced(df, preserve_nested_structure=True):
    """
    Enhanced sanitization that preserves nested structure while fixing column names.

    Args:
        df (DataFrame): The PySpark DataFrame to sanitize
        preserve_nested_structure (bool): Whether to preserve nested structures

    Returns:
        DataFrame: DataFrame with sanitized column names but preserved structure
    """
    if not preserve_nested_structure:
        # Fall back to original behavior
        return sanitize_dataframe_columns(df, preserve_structs=False)

    original_schema = df.schema
    sanitized_schema = sanitize_schema_recursive(original_schema)

    # Generate select expressions for the transformation
    select_expressions = generate_select_expressions(original_schema, sanitized_schema)

    # Apply the transformation
    result_df = df.select(*select_expressions)

    return result_df


def create_sanitized_schema_from_original_enhanced(original_schema):
    """
    Create a sanitized schema that preserves all nested structures.

    Args:
        original_schema (StructType): Original schema

    Returns:
        StructType: Sanitized schema with all structures preserved
    """
    return sanitize_schema_recursive(original_schema)


def apply_schema_with_enhanced_sanitization(df, target_schema=None):
    """
    Apply enhanced sanitization that preserves nested structures.

    Args:
        df (DataFrame): Source DataFrame
        target_schema (StructType): Optional target schema to apply

    Returns:
        DataFrame: DataFrame with sanitized columns and preserved structure
    """
    # Apply enhanced sanitization
    sanitized_df = sanitize_dataframe_columns_enhanced(df, preserve_nested_structure=True)

    # If target schema is provided, ensure compatibility
    if target_schema:
        sanitized_target_schema = sanitize_schema_recursive(target_schema)
        current_columns = set(sanitized_df.columns)
        target_columns = set(field.name for field in sanitized_target_schema.fields)

        # Add missing columns as nulls
        for col in target_columns - current_columns:
            sanitized_df = sanitized_df.withColumn(col, F.lit(None))

        # Select columns in target schema order
        sanitized_df = sanitized_df.select(*[field.name for field in sanitized_target_schema.fields])

    return sanitized_df


# Keep original functions for backward compatibility
def sanitize_schema(schema, convert_to_json=True):
    """
    Original sanitize_schema function for backward compatibility.
    """
    if not convert_to_json:
        return sanitize_schema_recursive(schema)

    def sanitize_field(field):
        sanitized_name = sanitize_column_name(field.name)

        if isinstance(field.dataType, StructType):
            # Check if any nested field has invalid characters
            has_invalid_nested = any(
                sanitize_column_name(nested_field.name) != nested_field.name
                for nested_field in field.dataType.fields
            )

            if has_invalid_nested and convert_to_json:
                # Convert to string type (will be converted to JSON in DataFrame processing)
                from pyspark.sql.types import StringType
                return StructField(sanitized_name, StringType(), field.nullable, field.metadata)
            else:
                # Recursively sanitize nested struct fields
                sanitized_fields = [sanitize_field(nested_field) for nested_field in field.dataType.fields]
                return StructField(sanitized_name, StructType(sanitized_fields), field.nullable, field.metadata)
        else:
            return StructField(sanitized_name, field.dataType, field.nullable, field.metadata)

    return StructType([sanitize_field(field) for field in schema.fields])


def check_struct_field_validity(struct_type):
    """
    Check if a struct has any fields with invalid characters.
    """
    for field in struct_type.fields:
        if sanitize_column_name(field.name) != field.name:
            return True
        if isinstance(field.dataType, StructType):
            if check_struct_field_validity(field.dataType):
                return True
    return False


def sanitize_dataframe_columns(df, preserve_structs=True):
    """
    Original sanitize_dataframe_columns function for backward compatibility.
    """
    from pyspark.sql.types import StructType

    # Get schema and identify columns to process
    schema = df.schema
    columns_to_convert = []
    columns_to_rename = {}

    for field in schema.fields:
        # Check if top-level column name needs sanitization
        sanitized_name = sanitize_column_name(field.name)
        if field.name != sanitized_name:
            columns_to_rename[field.name] = sanitized_name

        # Check if it's a struct with potentially invalid field names
        if isinstance(field.dataType, StructType):
            if preserve_structs:
                # Only convert to JSON if struct has invalid field names
                if check_struct_field_validity(field.dataType):
                    columns_to_convert.append(field.name)
            else:
                # Convert all structs to JSON (original behavior)
                columns_to_convert.append(field.name)

    # Start with the original DataFrame
    result_df = df

    # Convert problematic struct columns to JSON strings
    for col_name in columns_to_convert:
        final_col_name = columns_to_rename.get(col_name, col_name)
        print(f"Converting struct column '{col_name}' to JSON due to invalid nested field names")
        result_df = result_df.withColumn(col_name, F.to_json(F.col(col_name)))

    # Rename top-level columns with invalid names
    for old_name, new_name in columns_to_rename.items():
        if old_name not in columns_to_convert:  # Don't rename if already processed above
            print(f"Renaming column '{old_name}' to '{new_name}'")
            result_df = result_df.withColumnRenamed(old_name, new_name)

    return result_df