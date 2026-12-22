export type TypeKind =
  | 'void' | 'bool' | 'i8' | 'i16' | 'i32' | 'i64' | 'double'
  | 'string' | 'binary' | 'enum' | 'struct' | 'list' | 'set' | 'map';

export interface TypeDefinition {
  kind: TypeKind;
  name?: string;
  element?: TypeDefinition;
  key?: TypeDefinition;
  value?: TypeDefinition;
}

export interface FieldDefinition {
  id: number;
  name: string;
  type: TypeDefinition;
  required?: boolean;
  default?: string | number | boolean;
}

export interface MethodDefinition {
  name: string;
  returns: TypeDefinition;
  args: FieldDefinition[];
  throws: FieldDefinition[];
  oneway: boolean;
}

export type StructValue = Record<string, unknown>;
