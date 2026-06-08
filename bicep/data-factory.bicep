// Azure Data Factory for ERP incremental sync orchestration
// Maps to Python IncrementalSyncPipeline — see docs/azure-data-factory-design.md

@description('Azure region for deployment')
param location string = resourceGroup().location

@description('Data Factory instance name')
param dataFactoryName string

@description('Storage account resource ID for ADLS Gen2 linked service')
param storageAccountId string

@description('Storage account name for ADLS linked service')
param storageAccountName string

@description('ERP SQL Server FQDN (on-prem via Self-Hosted IR)')
param erpSqlServerFqdn string

@description('ERP database name')
param erpDatabaseName string = 'Sage100'

@description('Key Vault URI for stored credentials')
param keyVaultUri string

resource dataFactory 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: dataFactoryName
  location: location
  identity: {
    type: 'SystemAssigned'
  }
  properties: {}
}

// ADLS Gen2 linked service (Managed Identity auth in production)
resource adlsLinkedService 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: dataFactory
  name: 'ls_adls_erp_integration'
  properties: {
    type: 'AzureBlobFS'
    typeProperties: {
      url: 'https://${storageAccountName}.dfs.core.windows.net'
    }
    annotations: []
  }
}

// ERP SQL Server linked service (Self-Hosted Integration Runtime required for on-prem)
resource erpSqlLinkedService 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: dataFactory
  name: 'ls_erp_sql_server'
  properties: {
    type: 'SqlServer'
    typeProperties: {
      connectionString: {
        type: 'AzureKeyVaultSecret'
        store: {
          referenceName: 'ls_keyvault'
          type: 'LinkedServiceReference'
        }
        secretName: 'erp-sql-connection-string'
      }
      connectVia: {
        referenceName: 'ir-self-hosted-erp'
        type: 'IntegrationRuntimeReference'
      }
    }
    annotations: []
  }
  dependsOn: [
    keyVaultLinkedService
  ]
}

resource keyVaultLinkedService 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: dataFactory
  name: 'ls_keyvault'
  properties: {
    type: 'AzureKeyVault'
    typeProperties: {
      baseUrl: keyVaultUri
    }
    annotations: []
  }
}

// Incremental sync pipeline (skeleton — activities configured in ADF UI or ARM)
resource incrementalPipeline 'Microsoft.DataFactory/factories/pipelines@2018-06-01' = {
  parent: dataFactory
  name: 'pl_erp_incremental_sync'
  properties: {
    description: 'Watermark-based incremental sync for ERP entities. Maps to Python IncrementalSyncPipeline.'
    activities: [
      {
        name: 'ForEach_Entity'
        type: 'ForEach'
        typeProperties: {
          items: {
            value: '@pipeline().parameters.entityList'
            type: 'Expression'
          }
          activities: [
            {
              name: 'Lookup_Watermark'
              type: 'Lookup'
              typeProperties: {
                source: {
                  type: 'SqlServerSource'
                  sqlReaderQuery: 'SELECT watermark_value FROM integration.watermark WHERE entity_name = \'@{item()}\''
                }
                dataset: {
                  referenceName: 'ds_watermark_table'
                  type: 'DatasetReference'
                }
              }
            }
            {
              name: 'Copy_ERP_to_Raw'
              type: 'Copy'
              dependsOn: [
                {
                  activity: 'Lookup_Watermark'
                  dependencyConditions: ['Succeeded']
                }
              ]
              typeProperties: {
                source: {
                  type: 'SqlServerSource'
                  sqlReaderQuery: 'SELECT * FROM @{item()} WHERE DateUpdated > \'@{activity(\'Lookup_Watermark\').output.firstRow.watermark_value}\''
                }
                sink: {
                  type: 'ParquetSink'
                  storeSettings: {
                    type: 'AzureBlobFSWriteSettings'
                  }
                }
              }
            }
          ]
        }
      }
    ]
    parameters: {
      entityList: {
        type: 'Array'
        defaultValue: [
          'IM_ItemTransaction'
          'PO_PurchaseOrderHeader'
          'SO_SalesOrderHeader'
          'CI_Item'
          'AP_Vendor'
        ]
      }
    }
    annotations: ['erp-integration', 'incremental-sync']
  }
}

// Tumbling window trigger — every 4 hours (ADR-006)
resource tumblingTrigger 'Microsoft.DataFactory/factories/triggers@2018-06-01' = {
  parent: dataFactory
  name: 'trg_incremental_4h'
  properties: {
    type: 'TumblingWindowTrigger'
    typeProperties: {
      frequency: 'Hour'
      interval: 4
      startTime: '2024-01-01T00:00:00Z'
      delay: '00:15:00'
      maxConcurrency: 1
    }
    pipelines: [
      {
        pipelineReference: {
          referenceName: 'pl_erp_incremental_sync'
          type: 'PipelineReference'
        }
      }
    ]
  }
  dependsOn: [
    incrementalPipeline
  ]
}

output dataFactoryId string = dataFactory.id
output dataFactoryName string = dataFactory.name
output managedIdentityPrincipalId string = dataFactory.identity.principalId
