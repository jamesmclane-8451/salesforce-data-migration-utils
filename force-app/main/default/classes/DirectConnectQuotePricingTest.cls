@IsTest
private class DirectConnectQuotePricingTest {
    private class TestData {
        Id pricebookId;
        Account account;
        Contact contact;
        Opportunity opportunity;
        Quote quote;
    }

    private static void setTriggerStopper(Boolean value) {
        TriggerStopper.stopOpp = value;
        TriggerStopper.stopOppLine = value;
        TriggerStopper.stopQuote = value;
        TriggerStopper.stopQuoteLine = value;
    }

    private static TestData createBaseData() {
        return createBaseData(null);
    }

    private static TestData createBaseData(Id opportunityRecordTypeId) {
        TestData data = new TestData();
        data.pricebookId = Test.getStandardPricebookId();
        update new Pricebook2(
            Id = data.pricebookId,
            IsActive = true,
            Kroger_Rate_Type__c = 'Base Rate'
        );

        data.account = TestFactory.createAcct();
        data.account.Name = 'Direct Connect pricing test account';
        insert data.account;

        data.contact = TestFactory.createContact(data.account.Id);
        data.contact.FirstName = 'Direct';
        data.contact.LastName = 'Connect Test';
        data.contact.Email = 'direct.connect@example.test';
        insert data.contact;

        data.opportunity = new Opportunity(
            Name = 'Direct Connect pricing test opportunity',
            AccountId = data.account.Id,
            Amount = 100,
            TotalOpportunityQuantity = 1,
            StageName = 'Pipeline',
            CloseDate = Date.today(),
            Pricebook2Id = data.pricebookId,
            Product_Delivered__c = false,
            Beta_Project__c = false,
            First_Bill_Date__c = 'Upon Signature'
        );
        if (opportunityRecordTypeId != null) {
            data.opportunity.RecordTypeId = opportunityRecordTypeId;
        }
        QuoteSyncUtil.populateRequiredFields(data.opportunity);

        setTriggerStopper(true);
        insert data.opportunity;
        setTriggerStopper(false);

        data.quote = new Quote(
            Name = 'Direct Connect pricing test quote',
            OpportunityId = data.opportunity.Id,
            Pricebook2Id = data.pricebookId,
            ContactId = data.contact.Id,
            First_Bill_Date__c = 'Upon Signature',
            PO_Number__c = '00000'
        );
        QuoteSyncUtil.populateRequiredFields(data.quote);
        setTriggerStopper(true);
        insert data.quote;
        setTriggerStopper(false);
        return data;
    }

    private static PricebookEntry createProductAndEntry(
        Id pricebookId,
        String name,
        String level4,
        Decimal revenueShare
    ) {
        Product2 product = TestFactory.createProducts(1)[0];
        product.Base_Rate_Requirement__c = 'Not Required';
        product.Name = name;
        product.Level_4__c = level4;
        product.DLRS_Current_Revenue_Share_Percentage__c = revenueShare;
        product.Revenue_Schedule_Type__c = 'Monthly';
        product.CanUseRevenueSchedule = true;
        insert product;

        PricebookEntry entry = TestFactory.createEntry(pricebookId, product.Id);
        insert entry;
        return entry;
    }

    @IsTest
    static void directConnectTopLineCalculatesUnitPriceAndSyncs() {
        QuoteSyncUtil.isRunningTest = true;
        try {
            TestData data = createBaseData();
            PricebookEntry entry = createProductAndEntry(
                data.pricebookId,
                'Direct Connect Test Product',
                'Direct Connect',
                14
            );

            QuoteLineItem quoteLine = new QuoteLineItem(
                QuoteId = data.quote.Id,
                PricebookEntryId = entry.Id,
                Quantity = 1,
                UnitPrice = 1,
                Top_Line_Sales_Price__c = 10000,
                ServiceDate = Date.today()
            );
            QuoteSyncUtil.populateRequiredFields(quoteLine);
            insert quoteLine;

            quoteLine = [
                SELECT Id, UnitPrice, Top_Line_Sales_Price__c
                FROM QuoteLineItem
                WHERE Id = :quoteLine.Id
            ];
            System.assertEquals(
                1400,
                quoteLine.UnitPrice,
                '14% of a $10,000 top-line price must be $1,400.'
            );
            System.assertEquals(10000, quoteLine.Top_Line_Sales_Price__c);

            Test.startTest();
            data.opportunity.SyncedQuoteId = data.quote.Id;
            update data.opportunity;
            Test.stopTest();

            OpportunityLineItem opportunityLine = [
                SELECT UnitPrice, Top_Line_Sales_Price__c,
                       Top_Line_Total_Price__c
                FROM OpportunityLineItem
                WHERE OpportunityId = :data.opportunity.Id
                  AND PricebookEntryId = :entry.Id
                LIMIT 1
            ];
            System.assertEquals(
                10000,
                opportunityLine.Top_Line_Total_Price__c,
                'UCM-61188 AC3: with Quantity 1 the line top-line total must '
                + 'equal the entered Top Line Sales Price.'
            );
            System.assertEquals(
                1400,
                opportunityLine.UnitPrice,
                'Native Quote sync must retain the calculated UnitPrice.'
            );
            System.assertEquals(
                10000,
                opportunityLine.Top_Line_Sales_Price__c,
                'OpportunityLineItemHelper must copy the Quote top-line value.'
            );
        } finally {
            QuoteSyncUtil.isRunningTest = false;
            setTriggerStopper(false);
        }
    }

    @IsTest
    static void editingSyncedDirectConnectQuoteLineDoesNotThrowPreviouslySyncedError() {
        // UCM-55057: editing a synced Quote Line's Top_Line_Sales_Price__c for a
        // Direct Connect product on a Comms-record-type Opportunity must not
        // throw "Attempted to sync object ... which was previously synced in
        // this transaction." DirectConnectQuoteLinePricingTrigger must respect
        // TriggerStopper.stopQuoteLine the same way QuoteLineSyncTrigger does,
        // so it doesn't re-fire during the sync chain's own recursive
        // QuoteLineItem Database.update() calls.
        QuoteSyncUtil.isRunningTest = true;
        try {
            Id commsRecordTypeId = Schema.SObjectType.Opportunity
                .getRecordTypeInfosByDeveloperName()
                .get('Comms')
                .getRecordTypeId();
            TestData data = createBaseData(commsRecordTypeId);
            PricebookEntry entry = createProductAndEntry(
                data.pricebookId,
                'UCM-55057 Direct Connect TikTok Measurement',
                'Direct Connect',
                14
            );

            QuoteLineItem quoteLine = new QuoteLineItem(
                QuoteId = data.quote.Id,
                PricebookEntryId = entry.Id,
                Quantity = 1,
                UnitPrice = 1,
                Top_Line_Sales_Price__c = 10000,
                ServiceDate = Date.today()
            );
            QuoteSyncUtil.populateRequiredFields(quoteLine);
            insert quoteLine;

            Test.startTest();

            data.opportunity.SyncedQuoteId = data.quote.Id;
            update data.opportunity;

            Quote syncedQuote = [
                SELECT Id, IsSyncing
                FROM Quote
                WHERE Id = :data.quote.Id
            ];
            System.assertEquals(
                true,
                syncedQuote.IsSyncing,
                'Quote must be actively syncing to reproduce UCM-55057.'
            );

            QuoteLineItem lineToEdit = [
                SELECT Id, Top_Line_Sales_Price__c
                FROM QuoteLineItem
                WHERE Id = :quoteLine.Id
            ];
            lineToEdit.Top_Line_Sales_Price__c = 20000;
            // Prior to the fix, this update threw INVALID_OPERATION:
            // "Attempted to sync object [Id] which was previously synced in
            // this transaction" and rolled back the whole transaction.
            update lineToEdit;

            Test.stopTest();

            QuoteLineItem updatedQuoteLine = [
                SELECT UnitPrice, Top_Line_Sales_Price__c
                FROM QuoteLineItem
                WHERE Id = :quoteLine.Id
            ];
            System.assertEquals(
                2800,
                updatedQuoteLine.UnitPrice,
                '14% of a $20,000 top-line price must be $2,800 after the edit.'
            );

            OpportunityLineItem pairedLine = [
                SELECT UnitPrice, Top_Line_Sales_Price__c
                FROM OpportunityLineItem
                WHERE OpportunityId = :data.opportunity.Id
                  AND PricebookEntryId = :entry.Id
                LIMIT 1
            ];
            System.assertEquals(
                2800,
                pairedLine.UnitPrice,
                'The paired Opportunity Line Item must reflect the '
                + 'recalculated Direct Connect price after the edit.'
            );
        } finally {
            QuoteSyncUtil.isRunningTest = false;
            setTriggerStopper(false);
        }
    }

    @IsTest
    static void nonDirectConnectPricingRemainsUnchanged() {
        QuoteSyncUtil.isRunningTest = true;
        try {
            TestData data = createBaseData();
            PricebookEntry entry = createProductAndEntry(
                data.pricebookId,
                'Non Direct Connect Test Product',
                'Something Else',
                14
            );

            // UCM-61188 AC4: the Quantity = 1 rule must not apply to
            // non-Direct Connect products.
            QuoteLineItem quoteLine = new QuoteLineItem(
                QuoteId = data.quote.Id,
                PricebookEntryId = entry.Id,
                Quantity = 1000,
                UnitPrice = 321,
                Top_Line_Sales_Price__c = 10000,
                ServiceDate = Date.today()
            );
            QuoteSyncUtil.populateRequiredFields(quoteLine);
            insert quoteLine;

            quoteLine = [
                SELECT UnitPrice, Top_Line_Sales_Price__c
                FROM QuoteLineItem
                WHERE Id = :quoteLine.Id
            ];
            System.assertEquals(
                321,
                quoteLine.UnitPrice,
                'Non-Direct Connect UnitPrice must not be changed.'
            );
            System.assertEquals(10000, quoteLine.Top_Line_Sales_Price__c);
        } finally {
            QuoteSyncUtil.isRunningTest = false;
            setTriggerStopper(false);
        }
    }

    @IsTest
    static void directConnectWithoutTopLineRetainsExistingPricing() {
        QuoteSyncUtil.isRunningTest = true;
        try {
            TestData data = createBaseData();
            PricebookEntry entry = createProductAndEntry(
                data.pricebookId,
                'Direct Connect Blank Top Line Test Product',
                'Direct Connect',
                12
            );

            QuoteLineItem quoteLine = new QuoteLineItem(
                QuoteId = data.quote.Id,
                PricebookEntryId = entry.Id,
                Quantity = 1,
                UnitPrice = 517,
                ServiceDate = Date.today()
            );
            QuoteSyncUtil.populateRequiredFields(quoteLine);
            insert quoteLine;

            quoteLine = [
                SELECT UnitPrice, Top_Line_Sales_Price__c
                FROM QuoteLineItem
                WHERE Id = :quoteLine.Id
            ];
            System.assertEquals(
                517,
                quoteLine.UnitPrice,
                'Existing Direct Connect behavior must remain until a top-line '
                + 'price is entered.'
            );
            System.assertEquals(null, quoteLine.Top_Line_Sales_Price__c);
        } finally {
            QuoteSyncUtil.isRunningTest = false;
            setTriggerStopper(false);
        }
    }


    @IsTest
    static void directConnectTopLineWithQuantityOtherThanOneIsBlockedOnInsert() {
        QuoteSyncUtil.isRunningTest = true;
        try {
            TestData data = createBaseData();
            PricebookEntry entry = createProductAndEntry(
                data.pricebookId,
                'Direct Connect Inflation Insert Test Product',
                'Direct Connect',
                14
            );

            QuoteLineItem quoteLine = new QuoteLineItem(
                QuoteId = data.quote.Id,
                PricebookEntryId = entry.Id,
                Quantity = 20000000,
                UnitPrice = 1,
                Top_Line_Sales_Price__c = 100000,
                ServiceDate = Date.today()
            );
            QuoteSyncUtil.populateRequiredFields(quoteLine);

            Database.SaveResult result = Database.insert(quoteLine, false);
            System.assert(
                !result.isSuccess(),
                'UCM-61188 AC1/AC2: a Direct Connect top-line price with '
                + 'Quantity other than 1 must not save.'
            );
            System.assertEquals(
                DirectConnectQuoteLinePricingService.QUANTITY_MUST_BE_ONE_MESSAGE,
                result.getErrors()[0].getMessage()
            );
            System.assertEquals(
                0,
                [SELECT COUNT() FROM QuoteLineItem WHERE QuoteId = :data.quote.Id]
            );
        } finally {
            QuoteSyncUtil.isRunningTest = false;
            setTriggerStopper(false);
        }
    }

    @IsTest
    static void directConnectTopLineWithQuantityOtherThanOneIsBlockedOnUpdate() {
        QuoteSyncUtil.isRunningTest = true;
        try {
            TestData data = createBaseData();
            PricebookEntry entry = createProductAndEntry(
                data.pricebookId,
                'Direct Connect Inflation Update Test Product',
                'Direct Connect',
                14
            );

            QuoteLineItem quoteLine = new QuoteLineItem(
                QuoteId = data.quote.Id,
                PricebookEntryId = entry.Id,
                Quantity = 1,
                UnitPrice = 1,
                Top_Line_Sales_Price__c = 100000,
                ServiceDate = Date.today()
            );
            QuoteSyncUtil.populateRequiredFields(quoteLine);
            insert quoteLine;

            quoteLine.Quantity = 20000000;
            Database.SaveResult result = Database.update(quoteLine, false);
            System.assert(
                !result.isSuccess(),
                'UCM-61188 AC2: changing Quantity away from 1 must be blocked.'
            );
            System.assertEquals(
                DirectConnectQuoteLinePricingService.QUANTITY_MUST_BE_ONE_MESSAGE,
                result.getErrors()[0].getMessage()
            );
            System.assertEquals(
                1,
                [SELECT Quantity FROM QuoteLineItem WHERE Id = :quoteLine.Id]
                    .Quantity
            );
        } finally {
            QuoteSyncUtil.isRunningTest = false;
            setTriggerStopper(false);
        }
    }

    @IsTest
    static void directConnectPerImpressionPricingAllowsAnyQuantity() {
        QuoteSyncUtil.isRunningTest = true;
        try {
            TestData data = createBaseData();
            PricebookEntry entry = createProductAndEntry(
                data.pricebookId,
                'Direct Connect Per Impression Test Product',
                'Direct Connect',
                14
            );

            // UCM-61188 AC5: per-impression Direct Connect lines (no
            // Top Line Sales Price) keep saving at real quantities.
            QuoteLineItem quoteLine = new QuoteLineItem(
                QuoteId = data.quote.Id,
                PricebookEntryId = entry.Id,
                Quantity = 20000000,
                UnitPrice = 0.0007,
                ServiceDate = Date.today()
            );
            QuoteSyncUtil.populateRequiredFields(quoteLine);
            insert quoteLine;

            quoteLine.UnitPrice = 0.0008;
            update quoteLine;

            quoteLine = [
                SELECT Quantity, UnitPrice, Top_Line_Sales_Price__c
                FROM QuoteLineItem
                WHERE Id = :quoteLine.Id
            ];
            System.assertEquals(20000000, quoteLine.Quantity);
            System.assertEquals(0.0008, quoteLine.UnitPrice);
            System.assertEquals(null, quoteLine.Top_Line_Sales_Price__c);
        } finally {
            QuoteSyncUtil.isRunningTest = false;
            setTriggerStopper(false);
        }
    }

    @IsTest
    static void directConnectAdQuoteLineUsesKpmMediaType() {
        QuoteSyncUtil.isRunningTest = true;
        try {
            TestData data = createBaseData();
            PricebookEntry entry = createProductAndEntry(
                data.pricebookId,
                'Direct Connect Media Type Test Product',
                'Direct Connect',
                14
            );

            QuoteLineItem quoteLine = new QuoteLineItem(
                QuoteId = data.quote.Id,
                PricebookEntryId = entry.Id,
                Quantity = 1,
                UnitPrice = 1,
                ServiceDate = Date.today()
            );
            QuoteSyncUtil.populateRequiredFields(quoteLine);
            insert quoteLine;

            AdQuote adQuote = new AdQuote(
                Name = 'Direct Connect media-type test Ad Quote',
                QuoteId = data.quote.Id
            );
            insert adQuote;
            AdQuoteLine adQuoteLine = new AdQuoteLine(
                Name = 'Direct Connect media-type test placement',
                AdQuoteId = adQuote.Id,
                QuoteLineItemId = quoteLine.Id
            );
            insert adQuoteLine;
            adQuoteLine = [
                SELECT Id, MediaType
                FROM AdQuoteLine
                WHERE Id = :adQuoteLine.Id
            ];
            System.assertEquals(
                'KPM',
                adQuoteLine.MediaType,
                'Direct Connect must select the KPM line-item configuration.'
            );
        } finally {
            QuoteSyncUtil.isRunningTest = false;
            setTriggerStopper(false);
        }
    }

    @IsTest
    static void nonDirectConnectAdQuoteLineMediaTypeRemainsUnchanged() {
        QuoteSyncUtil.isRunningTest = true;
        try {
            TestData data = createBaseData();
            PricebookEntry entry = createProductAndEntry(
                data.pricebookId,
                'Non Direct Connect Media Type Test Product',
                'Something Else',
                14
            );

            QuoteLineItem quoteLine = new QuoteLineItem(
                QuoteId = data.quote.Id,
                PricebookEntryId = entry.Id,
                Quantity = 1,
                UnitPrice = 1,
                ServiceDate = Date.today()
            );
            QuoteSyncUtil.populateRequiredFields(quoteLine);
            insert quoteLine;

            AdQuote adQuote = new AdQuote(
                Name = 'Non-Direct-Connect media-type test Ad Quote',
                QuoteId = data.quote.Id
            );
            insert adQuote;
            AdQuoteLine adQuoteLine = new AdQuoteLine(
                Name = 'Non-Direct-Connect media-type test placement',
                AdQuoteId = adQuote.Id,
                QuoteLineItemId = quoteLine.Id
            );
            insert adQuoteLine;
            adQuoteLine = [
                SELECT Id, MediaType
                FROM AdQuoteLine
                WHERE Id = :adQuoteLine.Id
            ];
            System.assertNotEquals(
                'KPM',
                adQuoteLine.MediaType,
                'The new routing must not affect non-Direct Connect products.'
            );
        } finally {
            QuoteSyncUtil.isRunningTest = false;
            setTriggerStopper(false);
        }
    }
}