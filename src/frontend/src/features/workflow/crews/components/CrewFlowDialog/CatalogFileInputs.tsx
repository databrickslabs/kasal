import type { CatalogController } from './hooks/useCatalogController';

/** The hidden file inputs behind the Import buttons. */
export default function CatalogFileInputs({ vm }: { vm: CatalogController }) {
  return (
    <>
      <input
        type="file"
        ref={vm.refs.flowFileInput}
        style={{ display: 'none' }}
        accept=".json"
        onChange={vm.handleImportFlow}
      />
      <input
        type="file"
        ref={vm.refs.bulkFileInput}
        style={{ display: 'none' }}
        accept=".json"
        onChange={vm.handleBulkImport}
      />
    </>
  );
}
