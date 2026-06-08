// ADLS Gen2 storage account for ERP integration landing zones
// Zones: raw, staging, processed, errors, watermarks

@description('Azure region for deployment')
param location string = resourceGroup().location

@description('Storage account name (globally unique, 3-24 lowercase alphanumeric)')
param storageAccountName string

@description('Enable hierarchical namespace for ADLS Gen2')
param enableHns bool = true

@description('Retention days for staging zone (short-lived)')
param stagingRetentionDays int = 7

@description('Retention days for error zone')
param errorRetentionDays int = 30

var containerName = 'erp-integration'

resource storageAccount 'Microsoft.Storage/storageAccounts@2023-01-01' = {
  name: storageAccountName
  location: location
  sku: {
    name: 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    accessTier: 'Hot'
    supportsHttpsTrafficOnly: true
    minimumTlsVersion: 'TLS1_2'
    isHnsEnabled: enableHns
    allowBlobPublicAccess: false
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-01-01' = {
  parent: storageAccount
  name: 'default'
  properties: {
    deleteRetentionPolicy: {
      enabled: true
      days: 30
    }
  }
}

resource container 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobService
  name: containerName
  properties: {
    publicAccess: 'None'
  }
}

// Lifecycle management: auto-delete staging and error blobs
resource lifecyclePolicy 'Microsoft.Storage/storageAccounts/managementPolicies@2023-01-01' = {
  parent: storageAccount
  name: 'default'
  properties: {
    policy: {
      rules: [
        {
          name: 'delete-staging-after-retention'
          enabled: true
          type: 'Lifecycle'
          definition: {
            filters: {
              blobTypes: ['blockBlob']
              prefixMatch: ['${containerName}/staging/']
            }
            actions: {
              baseBlob: {
                delete: {
                  daysAfterModificationGreaterThan: stagingRetentionDays
                }
              }
            }
          }
        }
        {
          name: 'delete-errors-after-retention'
          enabled: true
          type: 'Lifecycle'
          definition: {
            filters: {
              blobTypes: ['blockBlob']
              prefixMatch: ['${containerName}/errors/']
            }
            actions: {
              baseBlob: {
                delete: {
                  daysAfterModificationGreaterThan: errorRetentionDays
                }
              }
            }
          }
        }
      ]
    }
  }
}

output storageAccountId string = storageAccount.id
output storageAccountName string = storageAccount.name
output containerName string = containerName
output blobEndpoint string = storageAccount.properties.primaryEndpoints.blob
