// Azure Event Grid for ERP real-time event routing
// Sage 100 workaround: polling service publishes to this topic

@description('Azure region for deployment')
param location string = resourceGroup().location

@description('Event Grid custom topic name')
param eventGridTopicName string = 'eg-erp-integration'

@description('Data Factory resource ID for event subscription target')
param dataFactoryId string

@description('Email for dead-letter / failure alerts')
param alertEmail string

resource eventGridTopic 'Microsoft.EventGrid/topics@2023-12-15-preview' = {
  name: eventGridTopicName
  location: location
  properties: {
    inputSchema: 'EventGridSchema'
    publicNetworkAccess: 'Enabled'
  }
}

// Route inventory and order events to ADF event trigger
resource adfEventSubscription 'Microsoft.EventGrid/eventSubscriptions@2023-12-15-preview' = {
  scope: eventGridTopic
  name: 'es-erp-to-adf'
  properties: {
    destination: {
      endpointType: 'AzureFunction'
      properties: {
        resourceId: '${dataFactoryId}/providers/Microsoft.EventGrid/eventSubscriptions/adf-trigger'
      }
    }
    filter: {
      includedEventTypes: [
        'erp.inventory_change'
        'erp.order_created'
        'erp.order_updated'
        'erp.po_received'
        'erp.item_master_change'
      ]
      enableAdvancedFilteringOnArrays: true
    }
    eventDeliverySchema: 'EventGridSchema'
    retryPolicy: {
      maxDeliveryAttempts: 30
      eventTimeToLiveInMinutes: 1440
    }
  }
}

// Dead-letter storage for undelivered events
@description('Storage account resource ID for Event Grid dead-letter')
param deadLetterStorageAccountId string

resource deadLetterSubscription 'Microsoft.EventGrid/eventSubscriptions@2023-12-15-preview' = {
  scope: eventGridTopic
  name: 'es-dead-letter-monitor'
  properties: {
    destination: {
      endpointType: 'WebHook'
      properties: {
        endpointUrl: 'https://erp-integration-gateway.azurewebsites.net/webhooks/eventgrid-deadletter'
      }
    }
    filter: {
      isSubjectCaseSensitive: false
    }
    deadLetterDestination: {
      endpointType: 'StorageBlob'
      properties: {
        resourceId: deadLetterStorageAccountId
        blobContainerName: 'eventgrid-deadletter'
      }
    }
    retryPolicy: {
      maxDeliveryAttempts: 3
      eventTimeToLiveInMinutes: 60
    }
  }
}

output eventGridTopicId string = eventGridTopic.id
output eventGridEndpoint string = eventGridTopic.properties.endpoint
output eventGridTopicName string = eventGridTopic.name
