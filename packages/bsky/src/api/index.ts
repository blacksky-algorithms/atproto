import type { Server } from '@atproto/xrpc-server'
import type { AppContext } from '../context.js'
import getProfile from './app/bsky/actor/getProfile.js'
import getProfiles from './app/bsky/actor/getProfiles.js'
import getSuggestions from './app/bsky/actor/getSuggestions.js'
import searchActors from './app/bsky/actor/searchActors.js'
import searchActorsTypeahead from './app/bsky/actor/searchActorsTypeahead.js'
import aaBegin from './app/bsky/ageassurance/begin.js'
import aaGetConfig from './app/bsky/ageassurance/getConfig.js'
import aaGetState from './app/bsky/ageassurance/getState.js'
import createBookmark from './app/bsky/bookmark/createBookmark.js'
import deleteBookmark from './app/bsky/bookmark/deleteBookmark.js'
import getBookmarks from './app/bsky/bookmark/getBookmarks.js'
import dismissMatch from './app/bsky/contact/dismissMatch.js'
import getMatches from './app/bsky/contact/getMatches.js'
import getSyncStatus from './app/bsky/contact/getSyncStatus.js'
import importContacts from './app/bsky/contact/importContacts.js'
import removeData from './app/bsky/contact/removeData.js'
import sendNotification from './app/bsky/contact/sendNotification.js'
import startPhoneVerification from './app/bsky/contact/startPhoneVerification.js'
import verifyPhone from './app/bsky/contact/verifyPhone.js'
import createDraft from './app/bsky/draft/createDraft.js'
import deleteDraft from './app/bsky/draft/deleteDraft.js'
import getDrafts from './app/bsky/draft/getDrafts.js'
import updateDraft from './app/bsky/draft/updateDraft.js'
import getEmbedExternalView from './app/bsky/embed/getEmbedExternalView.js'
import getActorFeeds from './app/bsky/feed/getActorFeeds.js'
import getActorLikes from './app/bsky/feed/getActorLikes.js'
import getAuthorFeed from './app/bsky/feed/getAuthorFeed.js'
import getFeed from './app/bsky/feed/getFeed.js'
import getFeedGenerator from './app/bsky/feed/getFeedGenerator.js'
import getFeedGenerators from './app/bsky/feed/getFeedGenerators.js'
import getLikes from './app/bsky/feed/getLikes.js'
import getListFeed from './app/bsky/feed/getListFeed.js'
import getPostThread from './app/bsky/feed/getPostThread.js'
import getPosts from './app/bsky/feed/getPosts.js'
import getQuotes from './app/bsky/feed/getQuotes.js'
import getRepostedBy from './app/bsky/feed/getRepostedBy.js'
import getSuggestedFeeds from './app/bsky/feed/getSuggestedFeeds.js'
import getTimeline from './app/bsky/feed/getTimeline.js'
import searchPosts from './app/bsky/feed/searchPosts.js'
import searchPostsV2 from './app/bsky/feed/searchPostsV2.js'
import getActorStarterPacks from './app/bsky/graph/getActorStarterPacks.js'
import getBlocks from './app/bsky/graph/getBlocks.js'
import getFollowers from './app/bsky/graph/getFollowers.js'
import getFollows from './app/bsky/graph/getFollows.js'
import getKnownFollowers from './app/bsky/graph/getKnownFollowers.js'
import getList from './app/bsky/graph/getList.js'
import getListBlocks from './app/bsky/graph/getListBlocks.js'
import getListMutes from './app/bsky/graph/getListMutes.js'
import getLists from './app/bsky/graph/getLists.js'
import getListsWithMembership from './app/bsky/graph/getListsWithMembership.js'
import getMutes from './app/bsky/graph/getMutes.js'
import getRelationships from './app/bsky/graph/getRelationships.js'
import getStarterPack from './app/bsky/graph/getStarterPack.js'
import getStarterPacks from './app/bsky/graph/getStarterPacks.js'
import getStarterPacksWithMembership from './app/bsky/graph/getStarterPacksWithMembership.js'
import getSuggestedFollowsByActor from './app/bsky/graph/getSuggestedFollowsByActor.js'
import muteActor from './app/bsky/graph/muteActor.js'
import muteActorList from './app/bsky/graph/muteActorList.js'
import muteThread from './app/bsky/graph/muteThread.js'
import searchStarterPacks from './app/bsky/graph/searchStarterPacks.js'
import searchStarterPacksV2 from './app/bsky/graph/searchStarterPacksV2.js'
import unmuteActor from './app/bsky/graph/unmuteActor.js'
import unmuteActorList from './app/bsky/graph/unmuteActorList.js'
import unmuteThread from './app/bsky/graph/unmuteThread.js'
import getLabelerServices from './app/bsky/labeler/getServices.js'
import getGroupedNotifications from './app/bsky/notification/getGroupedNotifications.js'
import getPreferences from './app/bsky/notification/getPreferences.js'
import getUnreadCount from './app/bsky/notification/getUnreadCount.js'
import listActivitySubscriptions from './app/bsky/notification/listActivitySubscriptions.js'
import listNotifications from './app/bsky/notification/listNotifications.js'
import putActivitySubscription from './app/bsky/notification/putActivitySubscription.js'
import putPreferences from './app/bsky/notification/putPreferences.js'
import putPreferencesV2 from './app/bsky/notification/putPreferencesV2.js'
import registerPush from './app/bsky/notification/registerPush.js'
import unregisterPush from './app/bsky/notification/unregisterPush.js'
import updateSeen from './app/bsky/notification/updateSeen.js'
import getAgeAssuranceState from './app/bsky/unspecced/getAgeAssuranceState.js'
import getAtmosphereApps from './app/bsky/unspecced/getAtmosphereApps.js'
import getAtmosphereExploreTab from './app/bsky/unspecced/getAtmosphereExploreTab.js'
import getAtmosphereRecordView from './app/bsky/unspecced/getAtmosphereRecordView.js'
import getAtmosphereTimeline from './app/bsky/unspecced/getAtmosphereTimeline.js'
import getConfig from './app/bsky/unspecced/getConfig.js'
import getOnboardingSuggestedStarterPacks from './app/bsky/unspecced/getOnboardingSuggestedStarterPacks.js'
import getPopularFeedGenerators from './app/bsky/unspecced/getPopularFeedGenerators.js'
import getPostThreadOtherV2 from './app/bsky/unspecced/getPostThreadOtherV2.js'
import getPostThreadV2 from './app/bsky/unspecced/getPostThreadV2.js'
import getUnspeccedSuggestedFeeds from './app/bsky/unspecced/getSuggestedFeeds.js'
import getSuggestedOnboardingUsers from './app/bsky/unspecced/getSuggestedOnboardingUsers.js'
import getSuggestedStarterPacks from './app/bsky/unspecced/getSuggestedStarterPacks.js'
import getSuggestedUsers from './app/bsky/unspecced/getSuggestedUsers.js'
import getSuggestedUsersForDiscover from './app/bsky/unspecced/getSuggestedUsersForDiscover.js'
import getSuggestedUsersForExplore from './app/bsky/unspecced/getSuggestedUsersForExplore.js'
import getSuggestedUsersForSeeMore from './app/bsky/unspecced/getSuggestedUsersForSeeMore.js'
import getTaggedSuggestions from './app/bsky/unspecced/getTaggedSuggestions.js'
import getTrendingTopics from './app/bsky/unspecced/getTrendingTopics.js'
import getTrends from './app/bsky/unspecced/getTrends.js'
import initAgeAssurance from './app/bsky/unspecced/initAgeAssurance.js'
import getAccountInfos from './com/atproto/admin/getAccountInfos.js'
import getSubjectStatus from './com/atproto/admin/getSubjectStatus.js'
import updateSubjectStatus from './com/atproto/admin/updateSubjectStatus.js'
import resolveHandle from './com/atproto/identity/resolveHandle.js'
import queryLabels from './com/atproto/label/queryLabels.js'
import checkManagedSpaceAccess from './com/atproto/managedspace/checkAccess.js'
import getRecord from './com/atproto/repo/getRecord.js'
import fetchLabels from './com/atproto/temp/fetchLabels.js'
import checkCommunityMembership from './community/blacksky/actor/checkMembership.js'
import detachAudienceQuote from './community/blacksky/audience/detachQuote.js'
import ensureAudienceSpace from './community/blacksky/audience/ensure.js'
import getAudienceCloseFriends from './community/blacksky/audience/getCloseFriends.js'
import getAudienceMutuals from './community/blacksky/audience/getMutuals.js'
import getAudienceSpace from './community/blacksky/audience/getSpace.js'
import leaveAudienceCloseFriends from './community/blacksky/audience/leaveCloseFriends.js'
import listAudienceApps from './community/blacksky/audience/listApps.js'
import listAudienceCloseFriendsLeft from './community/blacksky/audience/listCloseFriendsLeft.js'
import listAudienceSpaces from './community/blacksky/audience/listSpaces.js'
import getActorBadges from './community/blacksky/badge/getBadges.js'
import grantBadge from './community/blacksky/badge/grantBadge.js'
import revokeBadge from './community/blacksky/badge/revokeBadge.js'
import getCalendarEventRsvps from './community/blacksky/calendar/getEventRsvps.js'
import getCalendarEvents from './community/blacksky/calendar/getEvents.js'
import getMyCalendarEvents from './community/blacksky/calendar/getMyEvents.js'
import deleteCommunityPost from './community/blacksky/feed/deletePost.js'
import getCommunityFeed from './community/blacksky/feed/getCommunityFeed.js'
import getCommunityPost from './community/blacksky/feed/getCommunityPost.js'
import getCommunityThread from './community/blacksky/feed/getCommunityThread.js'
import getCommunityTimeline from './community/blacksky/feed/getCommunityTimeline.js'
import getSpaceFeed from './community/blacksky/feed/getSpaceFeed.js'
import getSpacePostLikes from './community/blacksky/feed/getSpacePostLikes.js'
import getSpacePostQuotes from './community/blacksky/feed/getSpacePostQuotes.js'
import setThreadMute from './community/blacksky/feed/setThreadMute.js'
import submitCommunityPost from './community/blacksky/feed/submitPost.js'
import applyPeerModLabel from './community/blacksky/moderation/applyLabel.js'
import getMyPeerModLabels from './community/blacksky/moderation/getMyLabels.js'
import getMyPeerModPermissions from './community/blacksky/moderation/getMyPermissions.js'
import removePeerModLabel from './community/blacksky/moderation/removeLabel.js'
import getCommunityGroupedNotifications from './community/blacksky/notification/getGroupedNotifications.js'
import getCommunityUnreadCount from './community/blacksky/notification/getUnreadCount.js'
import listCommunityNotifications from './community/blacksky/notification/listNotifications.js'
import projectSpaceRecords from './community/blacksky/space/projectRecords.js'
import internalGetProfiles from './internal/bsky/actor/getProfiles.js'

export * as health from './health.js'

export * as wellKnown from './well-known.js'

export * as blobResolver from './blob-resolver.js'

export * as external from './external.js'

export * as sitemap from './sitemap.js'

export default function (server: Server, ctx: AppContext) {
  // app.bsky
  getTimeline(server, ctx)
  createBookmark(server, ctx)
  deleteBookmark(server, ctx)
  getBookmarks(server, ctx)
  createDraft(server, ctx)
  deleteDraft(server, ctx)
  getDrafts(server, ctx)
  updateDraft(server, ctx)
  getEmbedExternalView(server, ctx)
  dismissMatch(server, ctx)
  getMatches(server, ctx)
  getSyncStatus(server, ctx)
  importContacts(server, ctx)
  removeData(server, ctx)
  sendNotification(server, ctx)
  startPhoneVerification(server, ctx)
  verifyPhone(server, ctx)
  getActorFeeds(server, ctx)
  getSuggestedFeeds(server, ctx)
  getAuthorFeed(server, ctx)
  getFeed(server, ctx)
  getFeedGenerator(server, ctx)
  getFeedGenerators(server, ctx)
  getLikes(server, ctx)
  getListFeed(server, ctx)
  getQuotes(server, ctx)
  getPostThread(server, ctx)
  getPostThreadOtherV2(server, ctx)
  getPostThreadV2(server, ctx)
  getPosts(server, ctx)
  searchPosts(server, ctx)
  searchPostsV2(server, ctx)
  getActorLikes(server, ctx)
  getProfile(server, ctx)
  getProfiles(server, ctx)
  getRepostedBy(server, ctx)
  getActorStarterPacks(server, ctx)
  getBlocks(server, ctx)
  getListBlocks(server, ctx)
  getFollowers(server, ctx)
  getKnownFollowers(server, ctx)
  getFollows(server, ctx)
  getList(server, ctx)
  getLists(server, ctx)
  getListsWithMembership(server, ctx)
  getListMutes(server, ctx)
  getMutes(server, ctx)
  getRelationships(server, ctx)
  getStarterPack(server, ctx)
  getStarterPacks(server, ctx)
  getStarterPacksWithMembership(server, ctx)
  searchStarterPacks(server, ctx)
  searchStarterPacksV2(server, ctx)
  muteActor(server, ctx)
  unmuteActor(server, ctx)
  muteActorList(server, ctx)
  unmuteActorList(server, ctx)
  muteThread(server, ctx)
  unmuteThread(server, ctx)
  getSuggestedFollowsByActor(server, ctx)
  getTrendingTopics(server, ctx)
  getTrends(server, ctx)
  getOnboardingSuggestedStarterPacks(server, ctx)
  getSuggestedOnboardingUsers(server, ctx)
  getSuggestedStarterPacks(server, ctx)
  getSuggestedUsers(server, ctx)
  getSuggestedUsersForDiscover(server, ctx)
  getSuggestedUsersForExplore(server, ctx)
  getSuggestedUsersForSeeMore(server, ctx)
  getUnspeccedSuggestedFeeds(server, ctx)
  getLabelerServices(server, ctx)
  searchActors(server, ctx)
  searchActorsTypeahead(server, ctx)
  getSuggestions(server, ctx)
  getPreferences(server, ctx)
  getUnreadCount(server, ctx)
  listActivitySubscriptions(server, ctx)
  listNotifications(server, ctx)
  getGroupedNotifications(server, ctx)
  putActivitySubscription(server, ctx)
  updateSeen(server, ctx)
  putPreferences(server, ctx)
  putPreferencesV2(server, ctx)
  registerPush(server, ctx)
  unregisterPush(server, ctx)
  getAtmosphereApps(server, ctx)
  getAtmosphereExploreTab(server, ctx)
  getAtmosphereRecordView(server, ctx)
  getAtmosphereTimeline(server, ctx)
  getConfig(server, ctx)
  getPopularFeedGenerators(server, ctx)
  getTaggedSuggestions(server, ctx)
  getAgeAssuranceState(server, ctx)
  initAgeAssurance(server, ctx)
  aaGetConfig(server, ctx)
  aaGetState(server, ctx)
  aaBegin(server, ctx)
  // com.atproto
  getSubjectStatus(server, ctx)
  updateSubjectStatus(server, ctx)
  getAccountInfos(server, ctx)
  resolveHandle(server, ctx)
  getRecord(server, ctx)
  fetchLabels(server, ctx)
  queryLabels(server, ctx)
  checkManagedSpaceAccess(server, ctx)
  // internal.bsky
  internalGetProfiles(server, ctx)
  // community.blacksky
  deleteCommunityPost(server, ctx)
  getCommunityFeed(server, ctx)
  getCommunityPost(server, ctx)
  getCommunityThread(server, ctx)
  getSpaceFeed(server, ctx)
  setThreadMute(server, ctx)
  getCommunityTimeline(server, ctx)
  getSpacePostLikes(server, ctx)
  getSpacePostQuotes(server, ctx)
  submitCommunityPost(server, ctx)
  applyPeerModLabel(server, ctx)
  removePeerModLabel(server, ctx)
  getMyPeerModLabels(server, ctx)
  getMyPeerModPermissions(server, ctx)
  grantBadge(server, ctx)
  revokeBadge(server, ctx)
  getActorBadges(server, ctx)
  getCalendarEvents(server, ctx)
  getCalendarEventRsvps(server, ctx)
  getMyCalendarEvents(server, ctx)
  checkCommunityMembership(server, ctx)
  getCommunityUnreadCount(server, ctx)
  listCommunityNotifications(server, ctx)
  getCommunityGroupedNotifications(server, ctx)
  projectSpaceRecords(server, ctx)
  detachAudienceQuote(server, ctx)
  ensureAudienceSpace(server, ctx)
  getAudienceCloseFriends(server, ctx)
  getAudienceMutuals(server, ctx)
  getAudienceSpace(server, ctx)
  leaveAudienceCloseFriends(server, ctx)
  listAudienceApps(server, ctx)
  listAudienceCloseFriendsLeft(server, ctx)
  listAudienceSpaces(server, ctx)
}
