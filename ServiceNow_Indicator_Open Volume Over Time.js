var ticketObj = current;
var taskType = ticketObj.sys_class_name;
// EscalationSourceRecord
if (taskType == 'project_action'){
    var sourceTicketNum = current.ref_project_action.source_record;
    var gr = new GlideRecord('task');
    gr.addQuery('number', sourceTicketNum);
    gr.query();

    if (gr.next()){
        currentObj = gr;
    }
}
// Configuration variables ------------------------------------------
var CI = ticketObj.cmdb_ci;
var assignmentGroup = ticketObj.assignment_group;
var ticketNumber = ticketObj.number;

var WI;

if (taskType == 'incident'){
    WI = ticketObj.ref_incident.what_is_impacted;
    HW_Task_Found = hasHWIncTask(ticketNumber);
} else if (taskType == 'incident_task'){
    if(assignmentGroup=='Retail Hardware'){
        HW_Task_Found;
    }
}
var WI_Name = '';

var WI_CI;
if (WI){
    WI_Name = WI.name.toLowerCase();
    WI_CI = WI.cmdb;
}
// ------------------------------------------------------------------

var ssGTO = score_start.getGlideObject();
var snapshotDate = new GlideDateTime(ssGTO.getDate());

var wasOpen = false;


var bucket = getDomain(WI_Name, WI_CI, CI);
var output = incident_was_open(ticketNumber, snapshotDate) && (HW_Task_Found || bucket == 1) ? 1 : 0;
output;
if (output == 0) {
    ignore = true;
}

// ------------------------------------------------------------------
// FUNCTION DEFINITIONS ---------------------------------------------
// get_historical_open_status
function incident_was_open(ticketNumber, snapshot){
    var open_states = [
        'New',
        'In Progress',
        'On Hold'
    ];
    // Find the metric for the Assigned To Duration for the period of time
    var gr = new GlideRecord('incident_metric');
    var encodedQueryString = 
        'inc_number=' + ticketNumber + 
        '^mi_definition.name=Incident State Duration' + 
        '^mi_valueIN' + open_states.toString() + 
        '^mi_start<=' + snapshot + 
        '^mi_endISEMPTY^ORmi_end>=' + snapshot + 
        '';
    gr.addEncodedQuery(encodedQueryString);
    gr.query();
    if(gr.next()){
        return true;
    }
    return false;
}
// ------------------------------------------------------------------
function hasHWIncTask(ticetNumber){
    var gr = new GlideRecord('incident_task');
    gr.addQuery('incident.number',ticetNumber);
    gr.addQuery('assignment_group.name','Retail Hardware');
    gr.query();
    if(gr.next()){
        return true;
    } else {
        return false;
    }
}
// ------------------------------------------------------------------
// Validate if a provided person (name) has management over the CI, in anyway, or is the manager of someone who does.
function checkCiOwners(CI, domainOwner){
    if (!CI){return false;}
    var found = false;

    if( 
        // Support Owner
        CI.support_owner_base.name == domainOwner
        || CI.support_owner_base.manager.name == domainOwner

        // Business Function Owner
        || CI.owned_by.name == domainOwner
        || CI.owned_by.manager.name == domainOwner

        // Delivery Owner
        || CI.delivery_owner_base.name == domainOwner
        || CI.delivery_owner_base.manager.name == domainOwner
        
        // Service Owner
        || CI.managed_by.name == domainOwner
        || CI.managed_by.manager.name == domainOwner

        || CI.ref_cmdb_ci_business_app.it_application_owner.name == domainOwner
        || CI.ref_cmdb_ci_business_app.it_application_owner.manager.name == domainOwner
    ){
        found = true;
    }

    return found;
}
// ------------------------------------------------------------------
/*
Validate if a provided person (name) has management over the CI, in anyway, or is the manager of someone who does. If not, perform the same validation on any parent CI to this CI
*/
function checkCiRelOwners(CI, domainOwners){
    if (!CI){return false;}

    var found = false;
    var domainOwner;
    var i=0;
    while (!found && i<domainOwners.length){
        domainOwner = domainOwners[i];
        found = checkCiOwners(CI, domainOwner);

        var gr = new GlideRecord('cmdb_rel_ci');
        gr.addQuery('child.sys_id', CI.sys_id);
        gr.query();
        while (!found && gr.next()){
            found = checkCiOwners(gr.parent, domainOwner);
        }
        i++;
    }

    return found;
}

// ------------------------------------------------------------------
// perform various checks on awi and CI to determine if it belongs in one domain over another

function getDomain(WI_Name, WI_CI, CI) {
    var defaultBucket = 0; // Other
    if(!WI_CI && !CI){return defaultBucket;}
    var domainOwners = [];

    // used to exclude from Global Tech as the team handles a different Domain. 
    var BackOfficeSystemsSupport_DomainOwners = [
        'Bill LastName', // Main Owner, Eninggering Arm
        'Markie LastName', // under Bill but manager of twice-removed CI Owners
        'Josh LastName', // Main Owner, Business Arm
        'Carjil LastName', // One Off
        'Jeffrey LastName', // One Off Owner
        'Pauline LastName', // One Off Owner
        'Jenn LastName', // One Off Owner
    ];
    // ------------------------------------------------------------------
    // ------------------------------------------------------------------
    // NOTES: The hardware is often owned by tjis domain, while the software is often owned by other domains (such as the department scales and honeywell)
    // Bucket 1: Retail & Back Office
    domainOwners = [
        'Lucy LastName',
        'Justin LastName', // Main owner
        'Resh LastName', // manager that gets Dave LastName
        'Jo LastName', // under Lucy but grabs Erik LastName, who is Payments
        'Jon LastName', // Vendor Space
        'Tod LastName', // Retail Hardware
    ];

    if ( // Grab any Incident who has an IncidentTask assigned to "Retail Hardware"
        (
            checkCiRelOwners(CI, domainOwners)
            || checkCiRelOwners(WI_CI, domainOwners)
        )
        && !checkCiRelOwners(CI, BackOfficeSystemsSupport_DomainOwners)
        && !checkCiRelOwners(WI_CI, BackOfficeSystemsSupport_DomainOwners)
        && (
            WI_Name !== "food scale"
            && WI_Name !== "departmental scale (vendor 1)"
            && WI_Name !== "departmental scale (vendor2, 3, 4, or 5)"
            && WI_Name !== "digital signage & video boards"
            && WI_Name !== "seller central"
            && WI_Name !== "prime now"
            && WI_Name !== "supplier data"
            && WI_Name !== "item location"
            && WI_Name !== "floor plans"
            && WI_Name !== "debug tools"
            && WI_Name !== "handheld (point of sale)"
            && WI_Name !== "handheld unit (vendor 1, 2, oe 3)"
        )) {
        return 1; // Retail & Back Office
    }
    // ------------------------------------------------------------------
	// ------------------------------------------------------------------
    // Bucket 5: Back Office
    // doing this first b/c Bill is under Lucy so we want to check for his team first
    domainOwners = BackOfficeSystemsSupport_DomainOwners;
    if (
            checkCiRelOwners(CI, domainOwners)
            || checkCiRelOwners(WI_CI, domainOwners)
            || WI_Name.includes("office printer")
            || WI_Name.includes("insights")
            || WI_Name.includes("c accounts")
		) {
        return 5; // Back Office
    }
		    // ------------------------------------------------------------------
    // ------------------------------------------------------------------
    // Bucket 4: Networking, IAM, and Security
    // doing this first b/c Moe is under Lucy so we want to check for his team first
    domainOwners = [
        'Moe LastName', // Main Owner (EL under Lucy)
        'Bob LastName', // Manager of a couple people who own CI's (under Moe)
        'Christy LastName', // Manager of a couple people who own CI's (under Moe)
        'Romeo LastName', // Security Owner
        'Ronny LastName' // under Moe but manager of twice-removed CI Owners
    ];
    if (
        checkCiRelOwners(CI, domainOwners)
        || checkCiRelOwners(WI_CI, domainOwners)
        || WI_Name.includes("virtual desktop")
    ) {
        return 4; // Networking, IAM, and Security
    }

    // ------------------------------------------------------------------
    // ------------------------------------------------------------------
    // Bucket 2: Engineering Services
    domainOwners = ['Mark LastName']; // Main Owner
    if (
        checkCiRelOwners(CI, domainOwners)
        || checkCiRelOwners(WI_CI, domainOwners)
        || WI_Name.includes("supplier data")
        || WI_Name.includes("item location")
        || WI_Name.includes("floor plans")
        || WI_Name.includes("debug tools")
        || WI_Name !== "handheld (point of sale)"
         ||WI_Name !== "handheld unit (vendor 1, 2, oe 3)"
    ) {
        return 2; // Engineering Services
    }
    // ------------------------------------------------------------------
    // ------------------------------------------------------------------
    // Bucket 3: Digital Tech
    domainOwners = ['Betty LastName']; // Main Owner
    if (
        checkCiRelOwners(CI, domainOwners)
        || checkCiRelOwners(WI_CI, domainOwners)
        || WI_Name.includes("digital signage & video boards ")
        || WI_Name.includes("departmental scale (vendor2, 3, 4, or 5)")
        || WI_Name.includes("departmental radio / walkie talkie")
        || WI_Name.includes("seller central")
        || WI_Name.includes("prime now")
        || WI_Name.includes("food scale")
        || WI_Name.includes("departmental scale (vendor 1)")
    ) {
        return 3; // Digital Tech
    }
    // ------------------------------------------------------------------
    // ------------------------------------------------------------------
    // Bucket 6: Data & Analytics
    domainOwners = ['Amelia LastName']; // Main Owner
    if (
            checkCiRelOwners(CI, domainOwners)
            || checkCiRelOwners(WI_CI, domainOwners)
    ) {
        return 6; // Data & Analytics
    }

    // ------------------------------------------------------------------
    // ------------------------------------------------------------------
    // Additional buckets can be added here following the same pattern.
    return defaultBucket; // Other
}


