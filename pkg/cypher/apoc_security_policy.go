package cypher

// checkAPOCCollectionLimit applies the executor's operator policy to the
// evaluated list inputs before a bundled or native APOC function uses them.
func (e *StorageExecutor) checkAPOCCollectionLimit(name string, args []interface{}) error {
	if e == nil || e.apocSecurity == nil {
		return nil
	}
	if err := e.apocSecurity.ValidateSecurityCall(name, args); err != nil {
		return newSemanticError("Neo.ClientError.Security.Forbidden", "APOCCollectionLimit", err.Error())
	}
	return nil
}
